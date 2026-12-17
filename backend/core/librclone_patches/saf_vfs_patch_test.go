package main

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/bisync"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/rc"
)

func TestVfsEndpointsRegistration(t *testing.T) {
	endpoints := []string{
		"vfs/stream/list",
		"vfs/stream/stat",
		"vfs/stream/open",
		"vfs/stream/read",
		"vfs/stream/write",
		"vfs/stream/close",
		"vfs/stream/forget",
		"vfs/stream/busy",
	}

	for _, ep := range endpoints {
		if rc.Calls.Get(ep) == nil {
			t.Errorf("expected %s to be registered in rc.Calls", ep)
		}
	}
}

func TestVfsStreamOpenReadWriteClose(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := "test_stream_file.txt"
	content := "Hello VFS Streaming SAF Bridge!\nTesting range reads and writes."

	// 1. Open file for writing
	openWriteRes, err := rcVfsOpen(context.Background(), rc.Params{
		"fs":     tmpDir,
		"remote": filePath,
		"mode":   "w",
	})
	if err != nil {
		t.Fatalf("rcVfsOpen write failed: %v", err)
	}

	handleID, ok := openWriteRes["handle_id"].(int64)
	if !ok || handleID <= 0 {
		t.Fatalf("expected valid handle_id, got %v", openWriteRes["handle_id"])
	}

	// 2. Write content
	b64Data := base64.StdEncoding.EncodeToString([]byte(content))
	writeRes, err := rcVfsWrite(context.Background(), rc.Params{
		"handle_id": handleID,
		"offset":    int64(0),
		"data":      b64Data,
	})
	if err != nil {
		t.Fatalf("rcVfsWrite failed: %v", err)
	}
	bytesWritten, _ := writeRes["bytes_written"].(int)
	if bytesWritten != len(content) {
		t.Errorf("expected %d bytes written, got %d", len(content), bytesWritten)
	}

	// 3. Close write handle
	closeWriteRes, err := rcVfsClose(context.Background(), rc.Params{
		"handle_id": handleID,
	})
	if err != nil || closeWriteRes["success"] != true {
		t.Fatalf("rcVfsClose write handle failed: %v", err)
	}

	// 4. Open file for reading
	openReadRes, err := rcVfsOpen(context.Background(), rc.Params{
		"fs":     tmpDir,
		"remote": filePath,
		"mode":   "r",
	})
	if err != nil {
		t.Fatalf("rcVfsOpen read failed: %v", err)
	}

	readHandleID, ok := openReadRes["handle_id"].(int64)
	if !ok || readHandleID <= 0 {
		t.Fatalf("expected valid read handle_id, got %v", openReadRes["handle_id"])
	}

	size, _ := openReadRes["size"].(int64)
	if size != int64(len(content)) {
		t.Errorf("expected size %d, got %d", len(content), size)
	}

	// 5. Read chunk from offset 0
	readRes, err := rcVfsRead(context.Background(), rc.Params{
		"handle_id": readHandleID,
		"offset":    int64(0),
		"count":     int64(len(content)),
	})
	if err != nil {
		t.Fatalf("rcVfsRead failed: %v", err)
	}

	readDataB64, _ := readRes["data"].(string)
	decodedBytes, err := base64.StdEncoding.DecodeString(readDataB64)
	if err != nil {
		t.Fatalf("failed to decode base64 read data: %v", err)
	}

	if string(decodedBytes) != content {
		t.Errorf("expected read content %q, got %q", content, string(decodedBytes))
	}

	// 6. Close read handle
	closeReadRes, err := rcVfsClose(context.Background(), rc.Params{
		"handle_id": readHandleID,
	})
	if err != nil || closeReadRes["success"] != true {
		t.Fatalf("rcVfsClose read handle failed: %v", err)
	}
}

func TestVfsStreamListAndStat(t *testing.T) {
	tmpDir := t.TempDir()
	_ = os.WriteFile(tmpDir+"/sample1.txt", []byte("sample file 1"), 0644)
	_ = os.WriteFile(tmpDir+"/sample2.txt", []byte("sample file 22"), 0644)

	// 1. Stat file
	statRes, err := rcVfsStat(context.Background(), rc.Params{
		"fs":     tmpDir,
		"remote": "sample1.txt",
	})
	if err != nil {
		t.Fatalf("rcVfsStat failed: %v", err)
	}

	item, ok := statRes["item"].(rc.Params)
	if !ok {
		t.Fatalf("expected item in stat result")
	}
	if item["Name"] != "sample1.txt" {
		t.Errorf("expected Name 'sample1.txt', got %v", item["Name"])
	}

	// 2. List directory
	listRes, err := rcVfsList(context.Background(), rc.Params{
		"fs":     tmpDir,
		"remote": "",
	})
	if err != nil {
		t.Fatalf("rcVfsList failed: %v", err)
	}

	list, ok := listRes["list"].([]rc.Params)
	if !ok || len(list) < 2 {
		t.Fatalf("expected at least 2 entries in list, got %v", listRes)
	}

	// 3. Forget cache
	forgetRes, err := rcVfsForget(context.Background(), rc.Params{
		"fs": tmpDir,
	})
	if err != nil || forgetRes["success"] != true {
		t.Fatalf("rcVfsForget failed: %v", err)
	}
}

func TestVfsMountUnmount(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. Mount VFS with vfsOpt
	mountRes, err := rcVfsMount(context.Background(), rc.Params{
		"fs": tmpDir,
		"vfsOpt": map[string]interface{}{
			"DirCacheTime": "10m",
			"PollInterval": "1m",
		},
	})
	if err != nil {
		t.Fatalf("rcVfsMount failed: %v", err)
	}
	if mountRes["fs"] != tmpDir {
		t.Errorf("expected fs %q, got %v", tmpDir, mountRes["fs"])
	}

	v, err := getOrCreateVFS(tmpDir)
	if err != nil {
		t.Fatalf("getOrCreateVFS failed: %v", err)
	}
	if v.Opt.DirCacheTime.String() != "10m0s" {
		t.Errorf("expected DirCacheTime '10m0s', got %v", v.Opt.DirCacheTime.String())
	}
	if v.Opt.PollInterval != 0 {
		t.Errorf("expected no background polling, got PollInterval %v", v.Opt.PollInterval)
	}

	// 2. Test unmount drops VFS
	unmountRes, err := rcVfsUnmount(context.Background(), rc.Params{
		"fs": tmpDir,
	})
	if err != nil || unmountRes["success"] != true {
		t.Fatalf("rcVfsUnmount failed: %v", err)
	}

	vfsMutex.Lock()
	inst, _ := findMatchingVFS(tmpDir)
	vfsMutex.Unlock()
	if inst != nil {
		t.Errorf("expected VFS instance to be dropped after unmount, but still found")
	}
}

func TestStreamHandlersReportCreatedVFSOnce(t *testing.T) {
	tmpDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpDir, "a.txt"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	unmount := func() {
		if _, err := rcVfsUnmount(ctx, rc.Params{"fs": tmpDir}); err != nil {
			t.Fatalf("rcVfsUnmount failed: %v", err)
		}
	}
	defer unmount()

	v, err := getOrCreateVFS(tmpDir)
	if err != nil {
		t.Fatalf("getOrCreateVFS failed: %v", err)
	}
	again, err := getOrCreateVFS(tmpDir)
	if err != nil || again != v {
		t.Fatalf("second getOrCreateVFS should return the same instance, got %v, %v", again, err)
	}

	// A call that fails after the instance was created must not use up the report.
	if _, err := rcVfsStat(ctx, rc.Params{"fs": tmpDir, "remote": "missing.txt"}); err == nil {
		t.Fatal("stat of a missing file should fail")
	}
	res, err := rcVfsStat(ctx, rc.Params{"fs": tmpDir, "remote": "a.txt"})
	if err != nil {
		t.Fatalf("rcVfsStat failed: %v", err)
	}
	if res["created_vfs"] != true {
		t.Errorf("first successful answer should report created_vfs=true, got %v", res["created_vfs"])
	}
	res, err = rcVfsList(ctx, rc.Params{"fs": tmpDir, "remote": ""})
	if err != nil {
		t.Fatalf("rcVfsList failed: %v", err)
	}
	if res["created_vfs"] != false {
		t.Errorf("later answers should report created_vfs=false, got %v", res["created_vfs"])
	}

	// An instance made again after an unmount is reported again, by whichever handler answers.
	unmount()
	res, err = rcVfsList(ctx, rc.Params{"fs": tmpDir, "remote": ""})
	if err != nil {
		t.Fatalf("rcVfsList after unmount failed: %v", err)
	}
	if res["created_vfs"] != true {
		t.Errorf("list after unmount should report created_vfs=true, got %v", res["created_vfs"])
	}

	// An unmount drops a report nobody received.
	unmount()
	if _, err := rcVfsStat(ctx, rc.Params{"fs": tmpDir, "remote": "missing.txt"}); err == nil {
		t.Fatal("stat of a missing file should fail")
	}
	unmount()
	vfsMutex.Lock()
	pending := len(vfsUnannounced)
	vfsMutex.Unlock()
	if pending != 0 {
		t.Errorf("unmount should forget unreported instances, %d left", pending)
	}
}

func TestSetCacheDirAndWildcardUnmount(t *testing.T) {
	tmpDir := t.TempDir()
	cacheDir := t.TempDir()
	setBisyncTestPlatform(t, false)

	// 1. Set cache directory via rc
	setRes, err := rcSetCacheDir(context.Background(), rc.Params{
		"path": cacheDir,
	})
	if err != nil || setRes["success"] != true {
		t.Fatalf("rcSetCacheDir failed: %v", err)
	}

	expectedWorkdir := filepath.Join(cacheDir, "rclone", "bisync")
	if bisync.DefaultWorkdir != expectedWorkdir {
		t.Errorf("expected bisync.DefaultWorkdir %q, got %q", expectedWorkdir, bisync.DefaultWorkdir)
	}

	// 2. Mount two directories
	dir1 := tmpDir + "/dir1"
	dir2 := tmpDir + "/dir2"
	_ = os.MkdirAll(dir1, 0755)
	_ = os.MkdirAll(dir2, 0755)

	_, err = rcVfsMount(context.Background(), rc.Params{"fs": dir1})
	if err != nil {
		t.Fatalf("mount dir1 failed: %v", err)
	}
	_, err = rcVfsMount(context.Background(), rc.Params{"fs": dir2})
	if err != nil {
		t.Fatalf("mount dir2 failed: %v", err)
	}

	// 3. Wildcard unmount drops all
	unmountAllRes, err := rcVfsUnmount(context.Background(), rc.Params{"fs": "*"})
	if err != nil || unmountAllRes["success"] != true {
		t.Fatalf("rcVfsUnmount wildcard failed: %v", err)
	}

	vfsMutex.Lock()
	remaining := len(vfsInstances)
	vfsMutex.Unlock()
	if remaining != 0 {
		t.Errorf("expected 0 active VFS instances after wildcard unmount, got %d", remaining)
	}
}

func TestVfsFindMatchingHierarchy(t *testing.T) {
	tmpDir := t.TempDir()
	subDir := tmpDir + "/subfolder"
	_ = os.MkdirAll(subDir, 0755)

	_, err := rcVfsMount(context.Background(), rc.Params{"fs": tmpDir})
	if err != nil {
		t.Fatalf("mount root failed: %v", err)
	}

	_, err = rcVfsMount(context.Background(), rc.Params{"fs": subDir})
	if err != nil {
		t.Fatalf("mount sub failed: %v", err)
	}

	// Lookup subDir should match subDir exactly, not root tmpDir
	vfsMutex.Lock()
	subVFS, subKey := findMatchingVFS(subDir)
	rootVFS, rootKey := findMatchingVFS(tmpDir)
	vfsMutex.Unlock()

	if subVFS == nil || subKey != subDir {
		t.Errorf("expected exact match for subDir %q, got key %q", subDir, subKey)
	}
	if rootVFS == nil || rootKey != tmpDir {
		t.Errorf("expected exact match for root tmpDir %q, got key %q", tmpDir, rootKey)
	}
	if subVFS == rootVFS {
		t.Errorf("expected different VFS instances for root and subDir")
	}

	// Clean up
	_, _ = rcVfsUnmount(context.Background(), rc.Params{"fs": "*"})
}

func TestBisyncWorkdirWrapper(t *testing.T) {
	cacheDir := t.TempDir()
	setBisyncTestPlatform(t, false)
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	_, err := rcSetCacheDir(context.Background(), rc.Params{
		"path": cacheDir,
	})
	if err != nil {
		t.Fatalf("rcSetCacheDir failed: %v", err)
	}

	expectedWorkdir := filepath.Join(cacheDir, "rclone", "bisync")
	if bisync.DefaultWorkdir != expectedWorkdir {
		t.Errorf("expected bisync.DefaultWorkdir %q, got %q", expectedWorkdir, bisync.DefaultWorkdir)
	}

	call := rc.Calls.Get("sync/bisync")
	if call == nil {
		t.Fatal("expected sync/bisync call to be registered in rc")
	}

	// A saved default under /data/local/tmp and a missing workdir both move to the cache.
	for _, in := range []rc.Params{{"workdir": "/data/local/tmp/rclone/bisync"}, {}} {
		if err := fixBisyncWorkdir(in); err != nil {
			t.Fatal(err)
		}
		if in["workdir"] != expectedWorkdir {
			t.Errorf("expected workdir %q, got %v", expectedWorkdir, in["workdir"])
		}
	}
	if _, err := os.Stat(expectedWorkdir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fixBisyncWorkdir created the cache workdir or stat failed: %v", err)
	}

	for _, workdir := range []string{"/storage/emulated/0/bisync", "  ", " /data/local/tmp/bisync "} {
		in := rc.Params{"workdir": workdir}
		if err := fixBisyncWorkdir(in); err != nil {
			t.Fatal(err)
		}
		if in["workdir"] != workdir {
			t.Errorf("expected workdir %q to stay, got %q", workdir, in["workdir"])
		}
	}
}

func setBisyncTestPlatform(t *testing.T, android bool) {
	t.Helper()
	if android && os.PathSeparator != '/' {
		t.Skip("Android workdir tests require POSIX paths")
	}
	savedAndroid, savedWorkdir, savedCache := isAndroidOS, bisync.DefaultWorkdir, config.GetCacheDir()
	t.Cleanup(func() {
		isAndroidOS = savedAndroid
		bisync.DefaultWorkdir = savedWorkdir
		if err := config.SetCacheDir(savedCache); err != nil {
			t.Error(err)
		}
	})
	isAndroidOS = android
}

func TestAndroidBisyncWorkdir(t *testing.T) {
	setBisyncTestPlatform(t, true)
	for _, tc := range []struct {
		name, dataDir, want string
	}{
		{name: "private absolute path", dataDir: "  //data/user/0/com.rclone.manager/./ ", want: "/data/user/0/com.rclone.manager/bisync"},
		{name: "missing"},
		{name: "empty"},
		{name: "whitespace", dataDir: " \t "},
		{name: "relative", dataDir: "relative/data"},
		{name: "temporary root", dataDir: "/data/local/tmp"},
		{name: "temporary child", dataDir: "//data/local/tmp/data"},
		{name: "similar prefix", dataDir: "/data/local/tmp2", want: "/data/local/tmp2/bisync"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", tc.dataDir)
			if tc.name == "missing" {
				if err := os.Unsetenv("XDG_DATA_HOME"); err != nil {
					t.Fatal(err)
				}
			}
			if got := androidBisyncWorkdir(); got != tc.want {
				t.Errorf("androidBisyncWorkdir() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAndroidBisyncDefaultWorkdirIsIndependentOfCache(t *testing.T) {
	for _, mode := range []string{"valid", "empty", "relative"} {
		t.Run(mode, func(t *testing.T) {
			dataDir, cacheDir := t.TempDir(), t.TempDir()
			setBisyncTestPlatform(t, true)
			want := ""
			switch mode {
			case "valid":
				t.Setenv("XDG_DATA_HOME", dataDir)
				want = filepath.Join(dataDir, "bisync")
			case "empty":
				t.Setenv("XDG_DATA_HOME", "")
			case "relative":
				t.Setenv("XDG_DATA_HOME", "relative")
			}
			bisync.DefaultWorkdir = "/data/local/tmp/rclone/bisync"
			initAndroidBisyncWorkdir()
			if bisync.DefaultWorkdir != want {
				t.Fatalf("initial workdir = %q, want %q", bisync.DefaultWorkdir, want)
			}

			newCache := filepath.Join(cacheDir, "rclone")
			if out, err := rcSetCacheDir(context.Background(), rc.Params{"path": cacheDir}); err != nil || out["cache_dir"] != newCache {
				t.Fatalf("rcSetCacheDir = %v, %v, want cache %q", out, err, newCache)
			}
			if bisync.DefaultWorkdir != want {
				t.Fatalf("rcSetCacheDir changed the default workdir to %q", bisync.DefaultWorkdir)
			}
			if err := config.SetCacheDir("/data/local/tmp/rclone"); err != nil {
				t.Fatal(err)
			}
			t.Setenv("XDG_CACHE_HOME", cacheDir)
			ensureWritableCacheDir()
			if got := config.GetCacheDir(); got != newCache {
				t.Fatalf("ensureWritableCacheDir set cache to %q, want %q", got, newCache)
			}
			if bisync.DefaultWorkdir != want {
				t.Fatalf("ensureWritableCacheDir changed the default workdir to %q", bisync.DefaultWorkdir)
			}

			t.Setenv("XDG_DATA_HOME", cacheDir)
			in := rc.Params{}
			err := fixBisyncWorkdir(in)
			if want != "" {
				if err != nil || in["workdir"] != want {
					t.Fatalf("fixBisyncWorkdir set workdir to %v, error %v, want %q", in["workdir"], err, want)
				}
				return
			}
			if err == nil || err.Error() != "RCMAN_BISYNC_WORKDIR_UNAVAILABLE" || in["workdir"] != nil {
				t.Fatalf("missing default workdir resolved to %v with error %v", in["workdir"], err)
			}
			if _, rpcErr := rc.Calls.Get("sync/bisync").Fn(context.Background(), rc.Params{}); rpcErr == nil || rpcErr.Error() != err.Error() {
				t.Fatalf("sync/bisync error = %v, want %v", rpcErr, err)
			}
		})
	}
}

func TestFixAndroidBisyncWorkdir(t *testing.T) {
	setBisyncTestPlatform(t, true)
	dataDir := t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataDir)
	initAndroidBisyncWorkdir()
	target := filepath.Join(dataDir, "bisync")
	for _, workdir := range []any{"/storage/emulated/0/bisync", " /data/local/tmp2/bisync ", 42} {
		in := rc.Params{"workdir": workdir}
		if err := fixBisyncWorkdir(in); err != nil || in["workdir"] != workdir {
			t.Errorf("workdir %v changed to %v, error %v", workdir, in["workdir"], err)
		}
	}
	call := rc.Calls.Get("sync/bisync")
	if _, err := call.Fn(context.Background(), rc.Params{"workdir": 42}); !rc.IsErrParamInvalid(err) {
		t.Errorf("sync/bisync with non-string workdir returned %v, want ErrParamInvalid", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("default workdir was created or stat failed: %v", err)
	}
	for _, in := range []rc.Params{
		{}, {"workdir": ""}, {"workdir": " \t "}, {"workdir": "/data/local/tmp"},
		{"workdir": "/data/local/tmp/rclone/bisync"}, {"workdir": " //data/local/tmp/rclone/bisync "},
	} {
		if err := fixBisyncWorkdir(in); err != nil || in["workdir"] != target {
			t.Fatalf("workdir = %v, error %v, want %q", in["workdir"], err, target)
		}
		info, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		if !info.IsDir() || info.Mode().Perm() != 0700 {
			t.Errorf("created workdir with mode %v, want a directory with mode 0700", info.Mode())
		}
		if err := os.Remove(target); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAndroidBisyncWithInaccessibleDefaultWorkdir(t *testing.T) {
	path1, path2, cacheDir, dataDir, custom := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	setAndroidBisyncTestDirs(t, cacheDir, dataDir)
	writeBisyncTestFile(t, dataDir, "bisync", "not a directory")
	writeBisyncTestFile(t, path1, "first.txt", "first")

	var pathErr *os.PathError
	if err := fixBisyncWorkdir(rc.Params{}); !errors.As(err, &pathErr) {
		t.Fatalf("fixBisyncWorkdir error = %v, want a filesystem error", err)
	}
	ctx := context.Background()
	call := rc.Calls.Get("sync/bisync")
	in := rc.Params{"path1": path1, "path2": path2, "resync": true}
	if _, err := call.Fn(ctx, in); !errors.As(err, &pathErr) || !strings.HasPrefix(err.Error(), "RCMAN_BISYNC_WORKDIR_CREATE_FAILED: ") {
		t.Fatalf("sync/bisync error = %v, want the creation error code with a filesystem cause", err)
	}
	if _, err := rcSetCacheDir(ctx, rc.Params{"path": cacheDir}); err != nil {
		t.Fatal(err)
	}
	in["workdir"] = custom
	if out, err := call.Fn(ctx, in); err != nil || out["workDir"] != custom {
		t.Fatalf("sync/bisync with explicit workdir = %v, %v, want workdir %q", out, err, custom)
	}
	checkBisyncTestFile(t, path2, "first.txt", "first")
}

func setAndroidBisyncTestDirs(t *testing.T, cacheDir, dataDir string) {
	t.Helper()
	setBisyncTestPlatform(t, true)
	t.Setenv("XDG_CACHE_HOME", cacheDir)
	t.Setenv("TMPDIR", cacheDir)
	t.Setenv("XDG_DATA_HOME", dataDir)
	if _, err := rcSetCacheDir(context.Background(), rc.Params{"path": cacheDir}); err != nil {
		t.Fatal(err)
	}
	initAndroidBisyncWorkdir()
}

func runBisyncBatch(t *testing.T, path1, path2 string, resync bool, workdir string) rc.Params {
	t.Helper()
	call := rc.Calls.Get("job/batch")
	if call == nil {
		t.Fatal("job/batch is not registered")
	}
	input := map[string]any{"_path": "sync/bisync", "path1": path1, "path2": path2, "resync": resync}
	if workdir != "" {
		input["workdir"] = workdir
	}
	out, err := call.Fn(context.Background(), rc.Params{"inputs": []any{input}})
	if err != nil {
		t.Fatalf("job/batch failed: %v", err)
	}
	results, ok := out["results"].([]rc.Params)
	if !ok || len(results) != 1 {
		t.Fatalf("job/batch returned unexpected results: %v", out)
	}
	return results[0]
}

func writeBisyncTestFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func checkBisyncTestFile(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, name)
	got, err := os.ReadFile(path)
	if err != nil || string(got) != content {
		t.Fatalf("reading %s got %q, %v, want %q", path, got, err, content)
	}
}

func bisyncListings(t *testing.T, dir string) map[string]string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.lst"))
	if err != nil {
		t.Fatal(err)
	}
	listings := make(map[string]string, len(paths))
	for _, path := range paths {
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		listings[filepath.Base(path)] = string(content)
	}
	return listings
}

func TestAndroidBisyncBatchSurvivesCacheCleanup(t *testing.T) {
	path1, path2, cacheDir, dataDir, custom := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	setAndroidBisyncTestDirs(t, cacheDir, dataDir)
	workdir := filepath.Join(dataDir, "bisync")
	cacheWorkdir := filepath.Join(cacheDir, "rclone", "bisync")
	writeBisyncTestFile(t, path1, "first.txt", "first")
	writeBisyncTestFile(t, path1, "unchanged.txt", "unchanged")
	if result := runBisyncBatch(t, path1, path2, true, ""); result["workDir"] != workdir {
		t.Fatalf("initial bisync result = %v, want workdir %q", result, workdir)
	}
	checkBisyncTestFile(t, path2, "first.txt", "first")
	if len(bisyncListings(t, workdir)) != 2 || len(bisyncListings(t, cacheWorkdir)) != 0 {
		t.Fatal("expected both listings in the persistent workdir only")
	}
	if err := os.RemoveAll(cacheDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cacheDir, 0700); err != nil {
		t.Fatal(err)
	}
	writeBisyncTestFile(t, path1, "second.txt", "second")
	writeBisyncTestFile(t, path2, "first.txt", "changed on path2")
	if result := runBisyncBatch(t, path1, path2, false, ""); result["workDir"] != workdir {
		t.Fatalf("bisync after cache cleanup = %v, want workdir %q", result, workdir)
	}
	checkBisyncTestFile(t, path2, "second.txt", "second")
	checkBisyncTestFile(t, path1, "first.txt", "changed on path2")
	before := bisyncListings(t, workdir)
	if result := runBisyncBatch(t, path1, path2, true, custom); result["workDir"] != custom {
		t.Fatalf("bisync with explicit workdir = %v, want workdir %q", result, custom)
	}
	if len(bisyncListings(t, custom)) != 2 || !maps.Equal(before, bisyncListings(t, workdir)) {
		t.Fatal("expected custom listings and unchanged persistent listings")
	}
}

func TestAndroidBisyncBatchAbortsWithoutPersistentListings(t *testing.T) {
	path1, path2, cacheDir, dataDir := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	setAndroidBisyncTestDirs(t, cacheDir, dataDir)
	cacheWorkdir := filepath.Join(cacheDir, "rclone", "bisync")
	workdir := filepath.Join(dataDir, "bisync")
	writeBisyncTestFile(t, path1, "first.txt", "first")
	if result := runBisyncBatch(t, path1, path2, true, cacheWorkdir); result["workDir"] != cacheWorkdir {
		t.Fatalf("initial bisync result = %v, want workdir %q", result, cacheWorkdir)
	}
	oldListings := bisyncListings(t, cacheWorkdir)
	if len(oldListings) != 2 || len(bisyncListings(t, workdir)) != 0 {
		t.Fatal("expected both listings in the old cache workdir only")
	}
	writeBisyncTestFile(t, path1, "second.txt", "second")
	if result := runBisyncBatch(t, path1, path2, false, ""); result["error"] != bisync.ErrBisyncAborted.Error() {
		t.Fatalf("bisync without listings = %v, want %v", result, bisync.ErrBisyncAborted)
	}
	checkBisyncTestFile(t, path1, "first.txt", "first")
	checkBisyncTestFile(t, path1, "second.txt", "second")
	checkBisyncTestFile(t, path2, "first.txt", "first")
	if _, err := os.Stat(filepath.Join(path2, "second.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("new file was copied or stat failed: %v", err)
	}
	if !maps.Equal(oldListings, bisyncListings(t, cacheWorkdir)) || len(bisyncListings(t, workdir)) != 0 {
		t.Fatal("expected unchanged cache listings and no persistent listings")
	}
}

func TestVfsOpenFlags(t *testing.T) {
	cases := map[string]int{
		"":    os.O_RDONLY,
		"r":   os.O_RDONLY,
		"w":   os.O_RDWR | os.O_CREATE,
		"rw":  os.O_RDWR | os.O_CREATE,
		"wa":  os.O_RDWR | os.O_CREATE,
		"wt":  os.O_RDWR | os.O_CREATE | os.O_TRUNC,
		"rwt": os.O_RDWR | os.O_CREATE | os.O_TRUNC,
	}
	for mode, want := range cases {
		if got := vfsOpenFlags(mode); got != want {
			t.Errorf("vfsOpenFlags(%q) = %#x, want %#x", mode, got, want)
		}
	}
}

func TestVfsStreamTruncatingOverwriteDropsOldTail(t *testing.T) {
	tmpDir := t.TempDir()
	write := func(mode, content string) {
		t.Helper()
		res, err := rcVfsOpen(context.Background(), rc.Params{"fs": tmpDir, "remote": "doc.txt", "mode": mode})
		if err != nil {
			t.Fatalf("open %q: %v", mode, err)
		}
		handleID := res["handle_id"].(int64)
		if _, err := rcVfsWrite(context.Background(), rc.Params{
			"handle_id": handleID,
			"offset":    int64(0),
			"data":      base64.StdEncoding.EncodeToString([]byte(content)),
		}); err != nil {
			t.Fatalf("write %q: %v", mode, err)
		}
		if _, err := rcVfsClose(context.Background(), rc.Params{"handle_id": handleID}); err != nil {
			t.Fatalf("close %q: %v", mode, err)
		}
	}

	write("rw", "a much longer original text")
	write("rwt", "short")

	var got []byte
	deadline := time.Now().Add(15 * time.Second) // past the VFS write-back delay
	for {
		got, _ = os.ReadFile(filepath.Join(tmpDir, "doc.txt"))
		if string(got) == "short" || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if string(got) != "short" {
		t.Fatalf("expected truncated content %q, got %q", "short", got)
	}
}

func TestVfsStreamListSeesRemoteChangesWithoutPolling(t *testing.T) {
	tmpDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(tmpDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	names := func(dir string) map[string]bool {
		t.Helper()
		res, err := rcVfsList(context.Background(), rc.Params{"fs": tmpDir, "remote": dir})
		if err != nil {
			t.Fatalf("list %q: %v", dir, err)
		}
		found := map[string]bool{}
		list, _ := res["list"].([]rc.Params)
		for _, item := range list {
			found[item["Name"].(string)] = true
		}
		return found
	}

	if names("")["root.txt"] || names("sub")["inner.txt"] {
		t.Fatal("files exist before they were created")
	}
	v, err := getOrCreateVFS(tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	if v.Opt.PollInterval != 0 {
		t.Fatalf("SAF VFS polls the remote every %v", v.Opt.PollInterval)
	}

	// Written behind the VFS's back, as another device would change the remote.
	for _, file := range []string{"root.txt", filepath.Join("sub", "inner.txt")} {
		if err := os.WriteFile(filepath.Join(tmpDir, file), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if !names("")["root.txt"] {
		t.Error("root listing is stale")
	}
	if !names("sub")["inner.txt"] {
		t.Error("subdirectory listing is stale")
	}
}

func vfsBusy(t *testing.T) bool {
	t.Helper()
	res, err := rcVfsBusy(context.Background(), rc.Params{})
	if err != nil {
		t.Fatalf("rcVfsBusy failed: %v", err)
	}
	busy, ok := res["busy"].(bool)
	if !ok {
		t.Fatalf("expected a bool busy flag, got %v", res["busy"])
	}
	return busy
}

func TestVfsBusyUntilWriteBackUploaded(t *testing.T) {
	tmpDir := t.TempDir()
	openRes, err := rcVfsOpen(context.Background(), rc.Params{
		"fs":     tmpDir,
		"remote": "pending_upload.txt",
		"mode":   "w",
	})
	if err != nil {
		t.Fatalf("rcVfsOpen write failed: %v", err)
	}
	handleID := openRes["handle_id"].(int64)
	if _, err := rcVfsWrite(context.Background(), rc.Params{
		"handle_id": handleID,
		"offset":    int64(0),
		"data":      base64.StdEncoding.EncodeToString([]byte("uploaded after close")),
	}); err != nil {
		t.Fatalf("rcVfsWrite failed: %v", err)
	}
	if _, err := rcVfsClose(context.Background(), rc.Params{"handle_id": handleID}); err != nil {
		t.Fatalf("rcVfsClose failed: %v", err)
	}

	// The write-back delay holds the closed file in the queue.
	if !vfsBusy(t) {
		t.Fatal("expected the VFS to be busy with the closed file")
	}

	deadline := time.Now().Add(30 * time.Second)
	for vfsBusy(t) {
		if time.Now().After(deadline) {
			t.Fatal("uploads still pending after 30 seconds")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(tmpDir, "pending_upload.txt")); err != nil {
		t.Fatalf("expected the file to be uploaded: %v", err)
	}
}
