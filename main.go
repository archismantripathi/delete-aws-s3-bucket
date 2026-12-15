package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/mattn/go-colorable"
	"github.com/mattn/go-isatty"
)

const pageSize = 1000

var (
	bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	accountID  = regexp.MustCompile(`^[0-9]{12}$`)
)

type bucketTarget struct {
	s3        *s3.Client
	name      *string
	owner     *string
	versioned bool
	progress  *progress
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("s3-bucket-delete", flag.ContinueOnError)
	bucket := flags.String("bucket", "", "name of the general-purpose S3 bucket")
	region := flags.String("region", "", "AWS Region (defaults to the AWS config or environment)")
	profile := flags.String("profile", "", "AWS credentials profile (defaults to the AWS config or environment)")
	owner := flags.String("owner", "", "optional 12-digit AWS account ID of the bucket owner")
	confirm := flags.String("confirm", "", "repeat the bucket name to permanently delete it")
	workers := flags.Int("workers", 8, "concurrent delete requests (1–64)")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || !bucketName.MatchString(*bucket) {
		return fmt.Errorf("specify the bucket name with -bucket; run with -help for usage")
	}
	if strings.HasSuffix(*bucket, "--x-s3") {
		return fmt.Errorf("this tool supports general-purpose S3 buckets")
	}
	if *confirm != "" && *confirm != *bucket {
		return fmt.Errorf("-confirm must exactly match -bucket")
	}
	if *workers < 1 || *workers > 64 {
		return fmt.Errorf("-workers must be between 1 and 64")
	}

	target := bucketTarget{name: bucket}
	if *owner != "" {
		if !accountID.MatchString(*owner) {
			return fmt.Errorf("-owner must be a 12-digit AWS account ID")
		}
		target.owner = owner
	}
	client := awshttp.NewBuildableClient().WithTransportOptions(func(transport *http.Transport) {
		// Reuse connections for the workers and the concurrent list request.
		transport.MaxIdleConnsPerHost = max(transport.MaxIdleConnsPerHost, *workers+1)
	})
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(*region), config.WithSharedConfigProfile(*profile),
		config.WithHTTPClient(client),
		config.WithRetryMaxAttempts(8))
	if err != nil {
		return fmt.Errorf("load AWS configuration: %w", err)
	}
	if cfg.Region == "" {
		return fmt.Errorf("specify the bucket's AWS Region with -region")
	}
	target.s3 = s3.NewFromConfig(cfg)
	versioning, err := target.s3.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{
		Bucket: target.name, ExpectedBucketOwner: target.owner,
	})
	if err != nil {
		return fmt.Errorf("read versioning for %s in %s: %w", *bucket, cfg.Region, err)
	}
	switch versioning.Status {
	case types.BucketVersioningStatusEnabled, types.BucketVersioningStatusSuspended:
		target.versioned = true
	case "":
	default:
		return fmt.Errorf("unrecognized bucket versioning status %q", versioning.Status)
	}
	mfaRequired := versioning.MFADelete == types.MFADeleteStatusEnabled
	status := string(versioning.Status)
	if status == "" {
		status = "Never enabled"
	}
	fmt.Printf("Bucket: %s | Region: %s | Versioning: %s\n", *bucket, cfg.Region, status)

	if *confirm == "" || mfaRequired {
		objects, _, err := target.listObjects(ctx, 1, objectCursor{})
		if err != nil {
			return err
		}
		if *confirm == "" {
			uploads, err := target.listUploads(ctx, 1)
			if err != nil {
				return err
			}
			fmt.Printf("Preview | Objects, versions, or markers present: %t | Incomplete uploads present: %t | MFA Delete enabled: %t\n",
				len(objects) > 0, len(uploads) > 0, mfaRequired)
			fmt.Printf("To permanently delete this bucket, repeat the command with -confirm %s.\n", *bucket)
			return nil
		}
		if len(objects) > 0 {
			return fmt.Errorf("MFA Delete is enabled and object versions remain; S3 requires MFA-authenticated deletions")
		}
	}

	terminal := isatty.IsTerminal(os.Stdout.Fd()) && (runtime.GOOS == "windows" || os.Getenv("TERM") != "dumb")
	if terminal {
		restore := colorable.EnableColorsStdout(nil)
		defer restore()
	}
	target.progress = &progress{
		bucket: *bucket, region: cfg.Region, versioning: status, workers: *workers,
		terminal: terminal, totals: totals{phase: "Checking uploads"},
	}
	finish := target.progress.start()
	err = target.remove(ctx, *workers)
	finish(err)
	if err == nil && !terminal {
		fmt.Printf("Deleted bucket %s.\n", *bucket)
	}
	return err
}

func (t bucketTarget) remove(ctx context.Context, workers int) error {
	if err := t.abortUploads(ctx, workers); err != nil {
		return err
	}
	t.progress.setPhase("Deleting objects")
	if err := t.emptyObjects(ctx, workers); err != nil {
		return err
	}
	t.progress.setPhase("Deleting bucket")
	_, err := t.s3.DeleteBucket(ctx, &s3.DeleteBucketInput{
		Bucket: t.name, ExpectedBucketOwner: t.owner,
	})
	if hasCode(err, "BucketNotEmpty") {
		return fmt.Errorf("delete bucket: stop writers and retry; S3 reports that the bucket still contains data: %w", err)
	}
	if err != nil && !hasCode(err, "NoSuchBucket") {
		return fmt.Errorf("delete bucket: %w", err)
	}
	return nil
}

// Keep the listed size out of the DeleteObjects request. It is metadata for
// progress reporting, not a condition on the delete.
type listedObject struct {
	key, version *string
	size         *int64
	marker       bool
}

// Version IDs and continuation tokens are opaque. Only S3's URL-encoded keys
// and version-list key markers are decoded.
type objectCursor struct {
	key     string
	version string
	token   string
	more    bool
}

func (t bucketTarget) listObjects(ctx context.Context, limit int32, cursor objectCursor) ([]listedObject, objectCursor, error) {
	var objects []listedObject
	var next objectCursor
	if t.versioned {
		input := &s3.ListObjectVersionsInput{
			Bucket: t.name, ExpectedBucketOwner: t.owner, MaxKeys: aws.Int32(limit),
			EncodingType: types.EncodingTypeUrl,
		}
		if cursor.more {
			input.KeyMarker = aws.String(cursor.key)
			if cursor.version != "" {
				input.VersionIdMarker = aws.String(cursor.version)
			}
		}
		page, err := t.s3.ListObjectVersions(ctx, input)
		if err != nil {
			return nil, next, fmt.Errorf("list object versions: %w", err)
		}
		objects = make([]listedObject, 0, len(page.Versions)+len(page.DeleteMarkers))
		for _, item := range page.Versions {
			objects = append(objects, listedObject{key: item.Key, version: item.VersionId, size: item.Size})
		}
		for _, item := range page.DeleteMarkers {
			objects = append(objects, listedObject{key: item.Key, version: item.VersionId, marker: true})
		}
		if aws.ToBool(page.IsTruncated) {
			key, err := decodeKey(page.NextKeyMarker)
			if err != nil {
				return nil, next, fmt.Errorf("read next version-list marker: %w", err)
			}
			next = objectCursor{key: key, version: aws.ToString(page.NextVersionIdMarker), more: true}
		}
	} else {
		input := &s3.ListObjectsV2Input{
			Bucket: t.name, ExpectedBucketOwner: t.owner, MaxKeys: aws.Int32(limit),
			EncodingType: types.EncodingTypeUrl,
		}
		if cursor.more {
			input.ContinuationToken = aws.String(cursor.token)
		}
		page, err := t.s3.ListObjectsV2(ctx, input)
		if err != nil {
			return nil, next, fmt.Errorf("list objects: %w", err)
		}
		objects = make([]listedObject, 0, len(page.Contents))
		for _, item := range page.Contents {
			objects = append(objects, listedObject{key: item.Key, size: item.Size})
		}
		if aws.ToBool(page.IsTruncated) {
			if aws.ToString(page.NextContinuationToken) == "" {
				return nil, next, fmt.Errorf("S3 omitted the next object-list token")
			}
			next = objectCursor{token: *page.NextContinuationToken, more: true}
		}
	}
	if next.more && len(objects) == 0 {
		return nil, next, fmt.Errorf("S3 returned a truncated object listing without any entries")
	}
	if next.more && next == cursor {
		return nil, next, fmt.Errorf("S3 returned a repeated object-list cursor")
	}
	for i := range objects {
		key, err := decodeKey(objects[i].key)
		if err != nil {
			return nil, next, err
		}
		if t.versioned && aws.ToString(objects[i].version) == "" {
			return nil, next, fmt.Errorf("S3 omitted the version ID for key %q", key)
		}
		objects[i].key = aws.String(key)
	}
	return objects, next, nil
}

func decodeKey(encoded *string) (string, error) {
	if aws.ToString(encoded) == "" {
		return "", fmt.Errorf("S3 returned an empty key")
	}
	key, err := url.PathUnescape(*encoded)
	if err != nil || !utf8.ValidString(key) {
		return "", fmt.Errorf("S3 returned an invalid URL-encoded key %q", *encoded)
	}
	return key, nil
}

func (t bucketTarget) emptyObjects(ctx context.Context, workers int) error {
	for {
		// Start a fresh pass after the queue drains to verify the bucket is empty.
		page, cursor, err := t.listObjects(ctx, pageSize, objectCursor{})
		if err != nil || len(page) == 0 {
			return err
		}
		produce := func(ctx context.Context, submit func([]listedObject) error) error {
			for cursor.more {
				// A version cursor can point at the last entry in this page.
				// Use it before making that page available for deletion.
				next, after, err := t.listObjects(ctx, pageSize, cursor)
				if err != nil {
					return err
				}
				if err := submit(page); err != nil {
					return err
				}
				page, cursor = next, after
			}
			if len(page) == 0 {
				return nil
			}
			return submit(page)
		}
		if err := inParallel(ctx, workers, t.deleteObjects, produce); err != nil {
			return err
		}
	}
}

func (t bucketTarget) deleteObjects(ctx context.Context, objects []listedObject) error {
	t.progress.workerDelta(1)
	defer t.progress.workerDelta(-1)
	batch := objects[:0]
	for _, item := range objects {
		if canEncodeXML(*item.key) {
			batch = append(batch, item)
			continue
		}
		// Send keys containing XML-incompatible characters in the URI.
		_, err := t.s3.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: t.name, ExpectedBucketOwner: t.owner, Key: item.key, VersionId: item.version,
		})
		if err != nil {
			t.progress.requestFailed([]listedObject{item}, err)
			return fmt.Errorf("delete key %q (version %q): %w", *item.key, aws.ToString(item.version), err)
		}
		t.progress.recordDeleted([]listedObject{item})
	}
	var permanent error
	for attempt := 0; len(batch) > 0; attempt++ {
		ids := make([]types.ObjectIdentifier, len(batch))
		for i, item := range batch {
			ids[i] = types.ObjectIdentifier{Key: item.key, VersionId: item.version}
		}
		output, err := t.s3.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: t.name, ExpectedBucketOwner: t.owner,
			Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
		})
		if err != nil {
			t.progress.requestFailed(batch, err)
			return fmt.Errorf("delete batch of %d entries: %w", len(batch), err)
		}
		if len(output.Errors) == 0 {
			t.progress.recordDeleted(batch)
			return permanent
		}
		// Quiet mode reports only failures, including on an HTTP 200 response.
		retry, err := t.progress.partialResult(batch, output.Errors, attempt)
		if err != nil {
			permanent = err
		}
		if len(retry) == 0 {
			return permanent
		}
		batch = retry
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second << attempt):
		}
	}
	return permanent
}

func retryable(code string) bool {
	switch code {
	case "InternalError", "ServiceUnavailable", "SlowDown", "RequestTimeout":
		return true
	}
	return false
}

// Use the version as part of the identity. S3 can omit VersionId on an
// error, in which case we can only infer it if the key occurs once.
func (p *progress) partialResult(batch []listedObject, failures []types.Error, attempt int) ([]listedObject, error) {
	type objectID struct{ key, version string }
	index := make(map[objectID]int, len(batch))
	for i, item := range batch {
		keyOnly := objectID{key: *item.key}
		if _, seen := index[keyOnly]; seen {
			index[keyOnly] = -1
		} else {
			index[keyOnly] = i
		}
		if item.version != nil {
			index[objectID{*item.key, *item.version}] = i
		}
	}

	failed := make([]bool, len(batch))
	matches := make([]int, len(failures))
	for n, failure := range failures {
		id := objectID{aws.ToString(failure.Key), aws.ToString(failure.VersionId)}
		i, ok := index[id]
		if !ok || i < 0 || failed[i] {
			// Do not credit a size or retry an arbitrary version when the
			// response does not identify the unsuccessful entries.
			for _, f := range failures {
				p.recordFailure(failureDetail(aws.ToString(f.Key), aws.ToString(f.VersionId), aws.ToString(f.Code), aws.ToString(f.Message)))
			}
			return nil, errors.New("could not match all S3 errors to versions; this batch is excluded from deletion totals")
		}
		failed[i] = true
		matches[n] = i
	}
	var retry []listedObject
	var permanent error
	for n, failure := range failures {
		item := batch[matches[n]]
		code := aws.ToString(failure.Code)
		detail := failureDetail(*item.key, aws.ToString(item.version), code, aws.ToString(failure.Message))
		if attempt < 2 && retryable(code) {
			retry = append(retry, item)
			p.recordRetry(detail)
		} else {
			p.recordFailure(detail)
			permanent = errors.New("S3 rejected one or more deletions")
		}
	}
	succeeded := batch[:0]
	for i, item := range batch {
		if !failed[i] {
			succeeded = append(succeeded, item)
		}
	}
	p.recordDeleted(succeeded)
	return retry, permanent
}

func canEncodeXML(value string) bool {
	for _, r := range value {
		if r == '\t' || r == '\n' || r == '\r' ||
			r >= 0x20 && r <= 0xd7ff || r >= 0xe000 && r <= 0xfffd || r >= 0x10000 && r <= 0x10ffff {
			continue
		}
		return false
	}
	return true
}

func (t bucketTarget) listUploads(ctx context.Context, limit int32) ([]types.MultipartUpload, error) {
	page, err := t.s3.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{
		Bucket: t.name, ExpectedBucketOwner: t.owner, MaxUploads: aws.Int32(limit),
		EncodingType: types.EncodingTypeUrl,
	})
	if err != nil {
		return nil, fmt.Errorf("list incomplete multipart uploads: %w", err)
	}
	return page.Uploads, nil
}

func (t bucketTarget) abortUploads(ctx context.Context, workers int) error {
	for {
		uploads, err := t.listUploads(ctx, pageSize)
		if err != nil || len(uploads) == 0 {
			return err
		}
		produce := func(_ context.Context, submit func(types.MultipartUpload) error) error {
			for _, upload := range uploads {
				if err := submit(upload); err != nil {
					return err
				}
			}
			return nil
		}
		if err := inParallel(ctx, workers, t.abortUpload, produce); err != nil {
			return err
		}
	}
}

func (t bucketTarget) abortUpload(ctx context.Context, item types.MultipartUpload) error {
	t.progress.workerDelta(1)
	defer t.progress.workerDelta(-1)
	key, err := decodeKey(item.Key)
	if err != nil {
		return err
	}
	if aws.ToString(item.UploadId) == "" {
		return fmt.Errorf("S3 omitted the multipart upload ID for key %q", key)
	}
	_, err = t.s3.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: t.name, ExpectedBucketOwner: t.owner, Key: aws.String(key), UploadId: item.UploadId,
	})
	if hasCode(err, "NoSuchUpload") {
		return nil
	}
	if err != nil {
		if ctx.Err() == nil {
			t.progress.recordFailure(fmt.Sprintf("upload=%q key=%q error=%q", *item.UploadId, key, err))
		}
		return fmt.Errorf("abort multipart upload for key %q: %w", key, err)
	}
	t.progress.mu.Lock()
	t.progress.totals.uploads++
	t.progress.mu.Unlock()
	return nil
}

func hasCode(err error, code string) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == code
}

// Keep memory bounded even when listing is faster than deleting. On a worker
// error stop scheduling new requests, but let in-flight requests report their
// results. An interrupt cancels the underlying requests too.
func inParallel[T any](ctx context.Context, workers int, apply func(context.Context, T) error,
	produce func(context.Context, func(T) error) error) error {
	queueCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	jobs := make(chan T, workers)
	var group sync.WaitGroup
	for range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for job := range jobs {
				if queueCtx.Err() != nil {
					return
				}
				if err := apply(ctx, job); err != nil {
					cancel(err)
					return
				}
			}
		}()
	}
	submit := func(job T) error {
		select {
		case jobs <- job:
			return nil
		case <-queueCtx.Done():
			return context.Cause(queueCtx)
		}
	}
	if err := produce(queueCtx, submit); err != nil {
		cancel(err)
	}
	close(jobs)
	group.Wait()
	return context.Cause(queueCtx)
}

type totals struct {
	phase                                      string
	objects, bytes, markers, uploads           int64
	failed, retries, unknownSizes, unconfirmed int64
	busy                                       int
	lastFailure, lastRetry                     string
}

type progress struct {
	bucket, region, versioning string
	workers                    int
	terminal                   bool

	mu       sync.Mutex
	totals   totals
	failures []string
}

func (p *progress) setPhase(phase string) {
	p.mu.Lock()
	p.totals.phase = phase
	p.mu.Unlock()
}

func (p *progress) workerDelta(delta int) {
	p.mu.Lock()
	p.totals.busy += delta
	p.mu.Unlock()
}

func failureDetail(key, version, code, message string) string {
	if version == "" {
		return fmt.Sprintf("key=%q code=%q message=%q", key, code, message)
	}
	return fmt.Sprintf("key=%q version=%q code=%q message=%q", key, version, code, message)
}

func (p *progress) requestFailed(batch []listedObject, err error) {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorFault() == smithy.FaultClient {
		for _, item := range batch {
			p.recordFailure(failureDetail(*item.key, aws.ToString(item.version), apiErr.ErrorCode(), apiErr.ErrorMessage()))
		}
		return
	}
	// A lost response can leave deletions with an unknown outcome.
	p.mu.Lock()
	p.totals.unconfirmed += int64(len(batch))
	p.mu.Unlock()
}

func (p *progress) recordFailure(detail string) {
	p.mu.Lock()
	p.totals.failed++
	p.totals.lastFailure = detail
	// Scheduling stops on a permanent error. Retain the failures from all
	// in-flight batches so a screen refresh cannot erase the full list.
	p.failures = append(p.failures, detail)
	p.mu.Unlock()
}

func (p *progress) recordRetry(detail string) {
	p.mu.Lock()
	p.totals.retries++
	p.totals.lastRetry = detail
	p.mu.Unlock()
	if !p.terminal {
		fmt.Fprintln(os.Stderr, "Retrying", detail)
	}
}

func (p *progress) recordDeleted(entries []listedObject) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, item := range entries {
		if item.marker {
			p.totals.markers++
			continue
		}
		p.totals.objects++
		if item.size == nil {
			p.totals.unknownSizes++
		} else {
			p.totals.bytes += *item.size
		}
	}
}

func (p *progress) snapshot() totals {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.totals
}

func (p *progress) start() func(error) {
	finish := make(chan error)
	done := make(chan struct{})
	go func() {
		defer close(done)
		start := time.Now()
		last := start
		var previous totals
		if p.terminal {
			p.draw(p.snapshot(), totals{}, 0, 0, false)
		} else {
			fmt.Printf("Workers: %d | Maximum batch size: %d\n", p.workers, pageSize)
		}
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case err := <-finish:
				current := p.snapshot()
				current.phase = "Bucket deleted"
				if err != nil {
					current.phase = "Stopped"
				}
				elapsed := time.Since(start)
				if p.terminal {
					p.draw(current, totals{}, elapsed, elapsed, true)
				}
				for _, detail := range p.failures {
					fmt.Fprintln(os.Stderr, "Failed", detail)
				}
				if !p.terminal || len(p.failures) > 3 {
					fmt.Printf("Deleted %d objects/versions (%d bytes, %s) | Markers %d | Uploads aborted %d | Failed %d | Retries %d | Elapsed %s\n",
						current.objects, current.bytes, formatBytes(float64(current.bytes)), current.markers,
						current.uploads, current.failed, current.retries, elapsed.Round(time.Millisecond))
				}
				if current.unknownSizes > 0 {
					fmt.Printf("Byte totals exclude %d deleted objects/versions with missing sizes.\n", current.unknownSizes)
				}
				if current.unconfirmed > 0 {
					fmt.Printf("Unconfirmed deletions excluded from totals: %d\n", current.unconfirmed)
				}
				return
			case <-ticker.C:
				now := time.Now()
				current := p.snapshot()
				interval := now.Sub(last)
				if p.terminal {
					p.draw(current, previous, now.Sub(start), interval, false)
				} else {
					fmt.Printf("Deleted %d | %s | %.0f objects/s | %s/s | Markers %d | Uploads aborted %d | Failed %d | Retries %d\n",
						current.objects, formatBytes(float64(current.bytes)), float64(current.objects-previous.objects)/interval.Seconds(),
						formatBytes(float64(current.bytes-previous.bytes)/interval.Seconds()), current.markers, current.uploads, current.failed, current.retries)
				}
				last, previous = now, current
			}
		}
	}()
	return func(err error) {
		finish <- err
		<-done
	}
}

func (p *progress) draw(current, previous totals, elapsed, interval time.Duration, final bool) {
	color := func(code, text string) string {
		if os.Getenv("NO_COLOR") != "" {
			return text
		}
		return "\x1b[" + code + "m" + text + "\x1b[0m"
	}
	statusColor := "1;36"
	if current.phase == "Bucket deleted" {
		statusColor = "1;32"
	} else if current.phase == "Stopped" {
		statusColor = "1;31"
	}
	failed := groupNumber(current.failed)
	if current.failed > 0 {
		failed = color("1;31", failed)
	}
	rateLabel := "Current speed"
	countLabel := "Objects deleted"
	if p.versioning != "Never enabled" {
		countLabel = "Versions deleted"
	}
	if final {
		rateLabel = "Average speed"
		elapsed = elapsed.Round(time.Millisecond)
	} else {
		elapsed = elapsed.Round(time.Second)
	}
	seconds := max(interval.Seconds(), 0.001)
	speed := float64(current.objects-previous.objects) / seconds
	byteRate := float64(current.bytes-previous.bytes) / seconds
	rule := color("2", strings.Repeat("─", 66))

	// Build the entire frame before writing it to avoid flicker and interleaving.
	var frame strings.Builder
	frame.WriteString("\x1b[2J\x1b[H")
	fmt.Fprintf(&frame, "\n  %s   %s\n", color("1", "S3 BUCKET DELETION"), color(statusColor, current.phase))
	fmt.Fprintf(&frame, "  %s\n  %s   •   Versioning: %s\n", p.bucket, p.region, p.versioning)
	fmt.Fprintf(&frame, "  %s\n", rule)
	fmt.Fprintf(&frame, "  %-24s%-25s%s\n", countLabel, "Data deleted", "Failed")
	fmt.Fprintf(&frame, "  %s%s%s\n", color("1;32", fmt.Sprintf("%-24s", groupNumber(current.objects))),
		color("1;32", fmt.Sprintf("%-25s", formatBytes(float64(current.bytes)))), failed)
	fmt.Fprintf(&frame, "  %s\n", rule)
	fmt.Fprintf(&frame, "  %-20s%-22s%s\n", rateLabel, groupNumber(int64(speed+0.5))+" objects/s", formatBytes(byteRate)+"/s")
	fmt.Fprintf(&frame, "  %-20s%-22s%-16s%d / %d\n", "Elapsed", elapsed, "Busy workers", current.busy, p.workers)
	fmt.Fprintf(&frame, "  %-20s%-22s%-16s%s\n", "Delete markers", groupNumber(current.markers), "Retries", groupNumber(current.retries))
	fmt.Fprintf(&frame, "  %-20s%s\n", "Uploads aborted", groupNumber(current.uploads))
	if final {
		fmt.Fprintf(&frame, "  %-20s%s bytes\n", "Exact size", groupNumber(current.bytes))
	}
	if !final && current.lastRetry != "" {
		fmt.Fprintf(&frame, "\n  %s  %s\n", color("33", "Latest retry"), current.lastRetry)
	}
	if !final && current.lastFailure != "" {
		fmt.Fprintf(&frame, "\n  %s  %s\n", color("1;31", "Latest failure"), current.lastFailure)
	}
	fmt.Fprintln(&frame)
	fmt.Print(frame.String())
}

func groupNumber(value int64) string {
	s := strconv.FormatInt(value, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func formatBytes(bytes float64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%.0f B", bytes)
	}
	units := [...]string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	for _, unit := range units {
		bytes /= 1024
		if bytes < 1024 {
			return fmt.Sprintf("%.2f %s", bytes, unit)
		}
	}
	return fmt.Sprintf("%.2f EiB", bytes)
}
