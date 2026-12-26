//! A long recording doesn't need as much memory as the file is large. The only
//! test in this file, because it counts the memory of the whole program.

mod upload_server;

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::sync::atomic::{AtomicUsize, Ordering};

use audd::{AudD, EnterpriseOptions, Source};

struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

fn add(bytes: usize) {
    let now = NOW.fetch_add(bytes, Ordering::SeqCst) + bytes;
    MOST.fetch_max(now, Ordering::SeqCst);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add(layout.size());
        System.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        add(layout.size());
        System.alloc_zeroed(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        NOW.fetch_sub(layout.size(), Ordering::SeqCst);
        System.dealloc(pointer, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const SIZE: usize = 300_000_000;

#[tokio::test]
async fn long_recordings_are_not_copied_into_memory() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("show.wav");
    // A sparse file: it takes almost no space on the disk.
    File::create(&path).unwrap().set_len(SIZE as u64).unwrap();
    let sources = [
        ("a path", Source::from(path.as_path())),
        ("bytes", Source::from(vec![0u8; SIZE])),
    ];
    for (name, source) in sources {
        let (address, uploads) = upload_server::start(vec![503], || {});
        let audd = AudD::builder("test")
            .enterprise_base(address)
            .backoff_factor(0.0)
            .build()
            .unwrap();
        let before = NOW.load(Ordering::SeqCst);
        MOST.store(before, Ordering::SeqCst);
        audd.recognize_enterprise(source, EnterpriseOptions::default())
            .await
            .unwrap();
        let more = MOST.load(Ordering::SeqCst) - before;
        let uploads = uploads.lock().unwrap();
        assert_eq!(uploads.len(), 2, "{name}");
        assert!(uploads.iter().all(|u| u.received > SIZE as u64), "{name}");
        assert!(more < SIZE / 10, "{name}: {more} more bytes of memory");
    }
}
