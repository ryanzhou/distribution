package s3

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"gopkg.in/check.v1"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"

	"github.com/docker/distribution/context"
	storagedriver "github.com/docker/distribution/registry/storage/driver"
	"github.com/docker/distribution/registry/storage/driver/testsuites"
)

// Hook up gocheck into the "go test" runner.
func Test(t *testing.T) { check.TestingT(t) }

var s3DriverConstructor func(rootDirectory, storageClass string) (*Driver, error)
var skipS3 func() string

func newTestDriver(t *testing.T, handler http.Handler, chunkSize, multipartUploadMaxConcurrency int64) (*driver, func()) {
	server := httptest.NewServer(handler)

	config := aws.NewConfig().
		WithCredentials(credentials.NewStaticCredentials("access", "secret", "")).
		WithDisableSSL(true).
		WithEndpoint(server.URL).
		WithRegion("us-east-1").
		WithS3ForcePathStyle(true).
		WithMaxRetries(0)

	awsSession, err := session.NewSession(config)
	if err != nil {
		server.Close()
		t.Fatalf("failed to create AWS session: %v", err)
	}

	return &driver{
		S3:                            s3.New(awsSession),
		Bucket:                        "bucket",
		ChunkSize:                     chunkSize,
		MultipartUploadMaxConcurrency: multipartUploadMaxConcurrency,
	}, server.Close
}

func TestWriterUploadsFixedSizeParts(t *testing.T) {
	var mu sync.Mutex
	var partSizes []int

	driver, cleanup := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Query().Get("partNumber") == "" {
			http.Error(w, "unexpected S3 request", http.StatusBadRequest)
			return
		}

		body, err := ioutil.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "failed to read upload part body", http.StatusInternalServerError)
			return
		}

		mu.Lock()
		partSizes = append(partSizes, len(body))
		mu.Unlock()

		w.Header().Set("ETag", fmt.Sprintf("%q", r.URL.Query().Get("partNumber")))
		w.WriteHeader(http.StatusOK)
	}), 10, 1)
	defer cleanup()

	writer := driver.newWriter("key", "upload-id", nil)
	contents := bytes.Repeat([]byte("x"), 25)

	n, err := writer.Write(contents)
	if err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}
	if n != len(contents) {
		t.Fatalf("unexpected write count: got %d, want %d", n, len(contents))
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}

	expectedPartSizes := []int{10, 10, 5}
	mu.Lock()
	gotPartSizes := append([]int(nil), partSizes...)
	mu.Unlock()
	if !reflect.DeepEqual(gotPartSizes, expectedPartSizes) {
		t.Fatalf("unexpected upload part sizes: got %v, want %v", gotPartSizes, expectedPartSizes)
	}
	if writer.Size() != int64(len(contents)) {
		t.Fatalf("unexpected writer size: got %d, want %d", writer.Size(), len(contents))
	}
}

func TestWriterUploadsPartsConcurrently(t *testing.T) {
	part1Started := make(chan struct{})
	part2Started := make(chan struct{})
	handlerErr := make(chan error, 1)

	driver, cleanup := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Query().Get("partNumber") == "" {
			http.Error(w, "unexpected S3 request", http.StatusBadRequest)
			return
		}

		if _, err := ioutil.ReadAll(r.Body); err != nil {
			http.Error(w, "failed to read upload part body", http.StatusInternalServerError)
			return
		}

		switch r.URL.Query().Get("partNumber") {
		case "1":
			close(part1Started)
			select {
			case <-part2Started:
			case <-time.After(2 * time.Second):
				err := fmt.Errorf("part 2 did not start while part 1 was still uploading")
				select {
				case handlerErr <- err:
				default:
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		case "2":
			select {
			case <-part1Started:
			case <-time.After(2 * time.Second):
				err := fmt.Errorf("part 1 did not start before part 2")
				select {
				case handlerErr <- err:
				default:
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			close(part2Started)
		}

		w.Header().Set("ETag", fmt.Sprintf("%q", r.URL.Query().Get("partNumber")))
		w.WriteHeader(http.StatusOK)
	}), 10, 2)
	defer cleanup()

	writer := driver.newWriter("key", "upload-id", nil)
	contents := bytes.Repeat([]byte("x"), 20)

	n, err := writer.Write(contents)
	if err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}
	if n != len(contents) {
		t.Fatalf("unexpected write count: got %d, want %d", n, len(contents))
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}

	select {
	case err := <-handlerErr:
		t.Fatal(err)
	default:
	}
}

func TestWriterUploadsMultipleWritesWithInFlightParts(t *testing.T) {
	part1Started := make(chan struct{})
	unblockPart1 := make(chan struct{})

	driver, cleanup := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Query().Get("partNumber") == "" {
			http.Error(w, "unexpected S3 request", http.StatusBadRequest)
			return
		}

		if _, err := ioutil.ReadAll(r.Body); err != nil {
			http.Error(w, "failed to read upload part body", http.StatusInternalServerError)
			return
		}

		if r.URL.Query().Get("partNumber") == "1" {
			close(part1Started)
			select {
			case <-unblockPart1:
			case <-time.After(2 * time.Second):
				http.Error(w, "timed out waiting to unblock part 1", http.StatusInternalServerError)
				return
			}
		}

		w.Header().Set("ETag", fmt.Sprintf("%q", r.URL.Query().Get("partNumber")))
		w.WriteHeader(http.StatusOK)
	}), 10, 2)
	defer cleanup()

	writer := driver.newWriter("key", "upload-id", nil)

	if n, err := writer.Write(bytes.Repeat([]byte("x"), 10)); err != nil {
		t.Fatalf("unexpected first write error: %v", err)
	} else if n != 10 {
		t.Fatalf("unexpected first write count: got %d, want 10", n)
	}

	select {
	case <-part1Started:
	case <-time.After(2 * time.Second):
		t.Fatalf("part 1 did not start")
	}

	if n, err := writer.Write(bytes.Repeat([]byte("y"), 10)); err != nil {
		t.Fatalf("unexpected second write error: %v", err)
	} else if n != 10 {
		t.Fatalf("unexpected second write count: got %d, want 10", n)
	}

	close(unblockPart1)
	if err := writer.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
}

func TestWriterCloseReturnsAsyncUploadPartError(t *testing.T) {
	driver, cleanup := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Query().Get("partNumber") == "" {
			http.Error(w, "unexpected S3 request", http.StatusBadRequest)
			return
		}

		if _, err := ioutil.ReadAll(r.Body); err != nil {
			http.Error(w, "failed to read upload part body", http.StatusInternalServerError)
			return
		}

		http.Error(w, "upload failed", http.StatusInternalServerError)
	}), 10, 2)
	defer cleanup()

	writer := driver.newWriter("key", "upload-id", nil)
	contents := bytes.Repeat([]byte("x"), 10)

	n, err := writer.Write(contents)
	if err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}
	if n != len(contents) {
		t.Fatalf("unexpected write count: got %d, want %d", n, len(contents))
	}

	if err := writer.Close(); err == nil {
		t.Fatalf("expected close to return upload part error")
	}
}

func TestFromParametersMultipartUploadMaxConcurrency(t *testing.T) {
	parameters := map[string]interface{}{
		"region":  "us-east-1",
		"bucket":  "bucket",
		"encrypt": false,
	}

	d, err := FromParameters(parameters)
	if err != nil {
		t.Fatalf("unexpected FromParameters error: %v", err)
	}

	unwrapped := d.baseEmbed.Base.StorageDriver.(*driver)
	if unwrapped.MultipartUploadMaxConcurrency != defaultMultipartUploadMaxConcurrency {
		t.Fatalf("unexpected default multipart upload max concurrency: got %d, want %d", unwrapped.MultipartUploadMaxConcurrency, defaultMultipartUploadMaxConcurrency)
	}

	parameters["multipartuploadmaxconcurrency"] = 7
	d, err = FromParameters(parameters)
	if err != nil {
		t.Fatalf("unexpected FromParameters error: %v", err)
	}
	unwrapped = d.baseEmbed.Base.StorageDriver.(*driver)
	if unwrapped.MultipartUploadMaxConcurrency != 7 {
		t.Fatalf("unexpected multipart upload max concurrency: got %d, want 7", unwrapped.MultipartUploadMaxConcurrency)
	}

	parameters["multipartuploadmaxconcurrency"] = 101
	if _, err := FromParameters(parameters); err == nil {
		t.Fatalf("expected multipartuploadmaxconcurrency above 100 to fail")
	}

	parameters["multipartuploadmaxconcurrency"] = 0
	if _, err := FromParameters(parameters); err == nil {
		t.Fatalf("expected multipartuploadmaxconcurrency below 1 to fail")
	}
}

func init() {
	accessKey := os.Getenv("AWS_ACCESS_KEY")
	secretKey := os.Getenv("AWS_SECRET_KEY")
	bucket := os.Getenv("S3_BUCKET")
	encrypt := os.Getenv("S3_ENCRYPT")
	keyID := os.Getenv("S3_KEY_ID")
	secure := os.Getenv("S3_SECURE")
	skipVerify := os.Getenv("S3_SKIP_VERIFY")
	v4Auth := os.Getenv("S3_V4_AUTH")
	region := os.Getenv("AWS_REGION")
	objectACL := os.Getenv("S3_OBJECT_ACL")
	root, err := ioutil.TempDir("", "driver-")
	regionEndpoint := os.Getenv("REGION_ENDPOINT")
	sessionToken := os.Getenv("AWS_SESSION_TOKEN")
	if err != nil {
		panic(err)
	}
	defer os.Remove(root)

	s3DriverConstructor = func(rootDirectory, storageClass string) (*Driver, error) {
		encryptBool := false
		if encrypt != "" {
			encryptBool, err = strconv.ParseBool(encrypt)
			if err != nil {
				return nil, err
			}
		}

		secureBool := true
		if secure != "" {
			secureBool, err = strconv.ParseBool(secure)
			if err != nil {
				return nil, err
			}
		}

		skipVerifyBool := false
		if skipVerify != "" {
			skipVerifyBool, err = strconv.ParseBool(skipVerify)
			if err != nil {
				return nil, err
			}
		}

		v4Bool := true
		if v4Auth != "" {
			v4Bool, err = strconv.ParseBool(v4Auth)
			if err != nil {
				return nil, err
			}
		}

		parameters := DriverParameters{
			accessKey,
			secretKey,
			bucket,
			region,
			regionEndpoint,
			encryptBool,
			keyID,
			secureBool,
			skipVerifyBool,
			v4Bool,
			minChunkSize,
			defaultMultipartUploadMaxConcurrency,
			defaultMultipartCopyChunkSize,
			defaultMultipartCopyMaxConcurrency,
			defaultMultipartCopyThresholdSize,
			rootDirectory,
			storageClass,
			driverName + "-test",
			objectACL,
			sessionToken,
		}

		return New(parameters)
	}

	// Skip S3 storage driver tests if environment variable parameters are not provided
	skipS3 = func() string {
		if accessKey == "" || secretKey == "" || region == "" || bucket == "" || encrypt == "" {
			return "Must set AWS_ACCESS_KEY, AWS_SECRET_KEY, AWS_REGION, S3_BUCKET, and S3_ENCRYPT to run S3 tests"
		}
		return ""
	}

	testsuites.RegisterSuite(func() (storagedriver.StorageDriver, error) {
		return s3DriverConstructor(root, s3.StorageClassStandard)
	}, skipS3)
}

func TestEmptyRootList(t *testing.T) {
	if skipS3() != "" {
		t.Skip(skipS3())
	}

	validRoot, err := ioutil.TempDir("", "driver-")
	if err != nil {
		t.Fatalf("unexpected error creating temporary directory: %v", err)
	}
	defer os.Remove(validRoot)

	rootedDriver, err := s3DriverConstructor(validRoot, s3.StorageClassStandard)
	if err != nil {
		t.Fatalf("unexpected error creating rooted driver: %v", err)
	}

	emptyRootDriver, err := s3DriverConstructor("", s3.StorageClassStandard)
	if err != nil {
		t.Fatalf("unexpected error creating empty root driver: %v", err)
	}

	slashRootDriver, err := s3DriverConstructor("/", s3.StorageClassStandard)
	if err != nil {
		t.Fatalf("unexpected error creating slash root driver: %v", err)
	}

	filename := "/test"
	contents := []byte("contents")
	ctx := context.Background()
	err = rootedDriver.PutContent(ctx, filename, contents)
	if err != nil {
		t.Fatalf("unexpected error creating content: %v", err)
	}
	defer rootedDriver.Delete(ctx, filename)

	keys, _ := emptyRootDriver.List(ctx, "/")
	for _, path := range keys {
		if !storagedriver.PathRegexp.MatchString(path) {
			t.Fatalf("unexpected string in path: %q != %q", path, storagedriver.PathRegexp)
		}
	}

	keys, _ = slashRootDriver.List(ctx, "/")
	for _, path := range keys {
		if !storagedriver.PathRegexp.MatchString(path) {
			t.Fatalf("unexpected string in path: %q != %q", path, storagedriver.PathRegexp)
		}
	}
}

func TestStorageClass(t *testing.T) {
	if skipS3() != "" {
		t.Skip(skipS3())
	}

	rootDir, err := ioutil.TempDir("", "driver-")
	if err != nil {
		t.Fatalf("unexpected error creating temporary directory: %v", err)
	}
	defer os.Remove(rootDir)

	standardDriver, err := s3DriverConstructor(rootDir, s3.StorageClassStandard)
	if err != nil {
		t.Fatalf("unexpected error creating driver with standard storage: %v", err)
	}

	rrDriver, err := s3DriverConstructor(rootDir, s3.StorageClassReducedRedundancy)
	if err != nil {
		t.Fatalf("unexpected error creating driver with reduced redundancy storage: %v", err)
	}

	if _, err = s3DriverConstructor(rootDir, noStorageClass); err != nil {
		t.Fatalf("unexpected error creating driver without storage class: %v", err)
	}

	standardFilename := "/test-standard"
	rrFilename := "/test-rr"
	contents := []byte("contents")
	ctx := context.Background()

	err = standardDriver.PutContent(ctx, standardFilename, contents)
	if err != nil {
		t.Fatalf("unexpected error creating content: %v", err)
	}
	defer standardDriver.Delete(ctx, standardFilename)

	err = rrDriver.PutContent(ctx, rrFilename, contents)
	if err != nil {
		t.Fatalf("unexpected error creating content: %v", err)
	}
	defer rrDriver.Delete(ctx, rrFilename)

	standardDriverUnwrapped := standardDriver.Base.StorageDriver.(*driver)
	resp, err := standardDriverUnwrapped.S3.GetObject(&s3.GetObjectInput{
		Bucket: aws.String(standardDriverUnwrapped.Bucket),
		Key:    aws.String(standardDriverUnwrapped.s3Path(standardFilename)),
	})
	if err != nil {
		t.Fatalf("unexpected error retrieving standard storage file: %v", err)
	}
	defer resp.Body.Close()
	// Amazon only populates this header value for non-standard storage classes
	if resp.StorageClass != nil {
		t.Fatalf("unexpected storage class for standard file: %v", resp.StorageClass)
	}

	rrDriverUnwrapped := rrDriver.Base.StorageDriver.(*driver)
	resp, err = rrDriverUnwrapped.S3.GetObject(&s3.GetObjectInput{
		Bucket: aws.String(rrDriverUnwrapped.Bucket),
		Key:    aws.String(rrDriverUnwrapped.s3Path(rrFilename)),
	})
	if err != nil {
		t.Fatalf("unexpected error retrieving reduced-redundancy storage file: %v", err)
	}
	defer resp.Body.Close()
	if resp.StorageClass == nil {
		t.Fatalf("unexpected storage class for reduced-redundancy file: %v", s3.StorageClassStandard)
	} else if *resp.StorageClass != s3.StorageClassReducedRedundancy {
		t.Fatalf("unexpected storage class for reduced-redundancy file: %v", *resp.StorageClass)
	}

}

func TestOverThousandBlobs(t *testing.T) {
	if skipS3() != "" {
		t.Skip(skipS3())
	}

	rootDir, err := ioutil.TempDir("", "driver-")
	if err != nil {
		t.Fatalf("unexpected error creating temporary directory: %v", err)
	}
	defer os.Remove(rootDir)

	standardDriver, err := s3DriverConstructor(rootDir, s3.StorageClassStandard)
	if err != nil {
		t.Fatalf("unexpected error creating driver with standard storage: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 1005; i++ {
		filename := "/thousandfiletest/file" + strconv.Itoa(i)
		contents := []byte("contents")
		err = standardDriver.PutContent(ctx, filename, contents)
		if err != nil {
			t.Fatalf("unexpected error creating content: %v", err)
		}
	}

	// cant actually verify deletion because read-after-delete is inconsistent, but can ensure no errors
	err = standardDriver.Delete(ctx, "/thousandfiletest")
	if err != nil {
		t.Fatalf("unexpected error deleting thousand files: %v", err)
	}
}

func TestMoveWithMultipartCopy(t *testing.T) {
	if skipS3() != "" {
		t.Skip(skipS3())
	}

	rootDir, err := ioutil.TempDir("", "driver-")
	if err != nil {
		t.Fatalf("unexpected error creating temporary directory: %v", err)
	}
	defer os.Remove(rootDir)

	d, err := s3DriverConstructor(rootDir, s3.StorageClassStandard)
	if err != nil {
		t.Fatalf("unexpected error creating driver: %v", err)
	}

	ctx := context.Background()
	sourcePath := "/source"
	destPath := "/dest"

	defer d.Delete(ctx, sourcePath)
	defer d.Delete(ctx, destPath)

	// An object larger than d's MultipartCopyThresholdSize will cause d.Move() to perform a multipart copy.
	multipartCopyThresholdSize := d.baseEmbed.Base.StorageDriver.(*driver).MultipartCopyThresholdSize
	contents := make([]byte, 2*multipartCopyThresholdSize)
	rand.Read(contents)

	err = d.PutContent(ctx, sourcePath, contents)
	if err != nil {
		t.Fatalf("unexpected error creating content: %v", err)
	}

	err = d.Move(ctx, sourcePath, destPath)
	if err != nil {
		t.Fatalf("unexpected error moving file: %v", err)
	}

	received, err := d.GetContent(ctx, destPath)
	if err != nil {
		t.Fatalf("unexpected error getting content: %v", err)
	}
	if !bytes.Equal(contents, received) {
		t.Fatal("content differs")
	}

	_, err = d.GetContent(ctx, sourcePath)
	switch err.(type) {
	case storagedriver.PathNotFoundError:
	default:
		t.Fatalf("unexpected error getting content: %v", err)
	}
}
