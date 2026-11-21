#![allow(clippy::inline_always)]

mod common {
    use std::hash::{BuildHasher, Hash};
    use std::ptr::addr_of;

    use crate::{Guard, HashIndex, HashMap, TreeIndex};

    #[allow(clippy::struct_excessive_bools)]
    #[derive(Clone, Copy, Debug, Default)]
    pub struct Workload {
        pub size: usize,
        pub insert_local: bool,
        pub insert_remote: bool,
        pub scan: bool,
        pub read_local: bool,
        pub read_remote: bool,
        pub remove_local: bool,
        pub remove_remote: bool,
    }

    impl Workload {
        pub fn new(workload_size: usize) -> Self {
            let default = Self::default();
            Self {
                size: workload_size,
                ..default
            }
        }
        pub const fn mixed(self) -> Self {
            Self {
                insert_local: true,
                insert_remote: true,
                read_local: true,
                read_remote: true,
                remove_local: true,
                remove_remote: true,
                ..self
            }
        }
        pub const fn insert_local(self) -> Self {
            Self {
                insert_local: true,
                ..self
            }
        }
        pub const fn insert_remote(self) -> Self {
            Self {
                insert_remote: true,
                ..self
            }
        }
        pub const fn scan(self) -> Self {
            Self { scan: true, ..self }
        }
        pub const fn read_local(self) -> Self {
            Self {
                read_local: true,
                ..self
            }
        }
        pub const fn remove_local(self) -> Self {
            Self {
                remove_local: true,
                ..self
            }
        }
        pub const fn remove_remote(self) -> Self {
            Self {
                remove_remote: true,
                ..self
            }
        }
        pub const fn has_remote_op(&self) -> bool {
            self.insert_remote || self.read_remote || self.remove_remote
        }
    }

    pub trait BenchmarkOperation<K, V, H>: 'static + Send + Sync
    where
        K: 'static + Clone + Eq + Hash + Ord + Send + Sync,
        V: 'static + Clone + Send + Sync,
        H: 'static + BuildHasher + Send + Sync,
    {
        fn insert_async(&self, k: K, v: V) -> impl Future<Output = bool> + Send;
        fn read_async(&self, k: &K) -> impl Future<Output = bool> + Send;
        fn scan_async(&self) -> impl Future<Output = usize> + Send;
        fn remove_async(&self, k: &K) -> impl Future<Output = bool> + Send;
        fn insert_sync(&self, k: K, v: V) -> bool;
        fn read_sync(&self, k: &K) -> bool;
        fn scan_sync(&self) -> usize;
        fn remove_sync(&self, k: &K) -> bool;
        fn len(&self) -> usize;
    }

    impl<K, V, H> BenchmarkOperation<K, V, H> for HashMap<K, V, H>
    where
        K: 'static + Clone + Eq + Hash + Ord + Send + Sync,
        V: 'static + Clone + Send + Sync,
        H: 'static + BuildHasher + Send + Sync,
    {
        #[inline(always)]
        async fn insert_async(&self, k: K, v: V) -> bool {
            self.insert_async(k, v).await.is_ok()
        }
        #[inline(always)]
        async fn read_async(&self, k: &K) -> bool {
            self.read_async(k, |_, _| ()).await.is_some()
        }
        #[inline(always)]
        async fn scan_async(&self) -> usize {
            let mut scanned = 0;
            self.iter_async(|_, v| {
                if addr_of!(v) as usize != 0 {
                    scanned += 1;
                }
                true
            })
            .await;
            scanned
        }
        #[inline(always)]
        async fn remove_async(&self, k: &K) -> bool {
            self.remove_async(k).await.is_some()
        }
        #[inline(always)]
        fn insert_sync(&self, k: K, v: V) -> bool {
            self.insert_sync(k, v).is_ok()
        }
        #[inline(always)]
        fn read_sync(&self, k: &K) -> bool {
            self.read_sync(k, |_, _| ()).is_some()
        }
        #[inline(always)]
        fn scan_sync(&self) -> usize {
            let mut scanned = 0;
            self.iter_sync(|_, v| {
                if addr_of!(v) as usize != 0 {
                    scanned += 1;
                }
                true
            });
            scanned
        }

        #[inline(always)]
        fn remove_sync(&self, k: &K) -> bool {
            self.remove_sync(k).is_some()
        }
        #[inline(always)]
        fn len(&self) -> usize {
            self.len()
        }
    }

    impl<K, V, H> BenchmarkOperation<K, V, H> for HashIndex<K, V, H>
    where
        K: 'static + Clone + Eq + Hash + Ord + Send + Sync,
        V: 'static + Clone + Send + Sync,
        H: 'static + BuildHasher + Send + Sync,
    {
        #[inline(always)]
        async fn insert_async(&self, k: K, v: V) -> bool {
            self.insert_async(k, v).await.is_ok()
        }
        #[allow(clippy::unused_async_trait_impl)]
        #[inline(always)]
        async fn read_async(&self, k: &K) -> bool {
            self.peek_with(k, |_, _| ()).is_some()
        }
        #[inline(always)]
        async fn scan_async(&self) -> usize {
            let mut scanned = 0;
            self.iter_async(|_, v| {
                if addr_of!(v) as usize != 0 {
                    scanned += 1;
                }
                true
            })
            .await;
            scanned
        }
        #[inline(always)]
        async fn remove_async(&self, k: &K) -> bool {
            self.remove_async(k).await
        }
        #[inline(always)]
        fn insert_sync(&self, k: K, v: V) -> bool {
            self.insert_sync(k, v).is_ok()
        }
        #[inline(always)]
        fn read_sync(&self, k: &K) -> bool {
            self.peek_with(k, |_, _| ()).is_some()
        }
        #[inline(always)]
        fn scan_sync(&self) -> usize {
            let guard = Guard::new();
            self.iter(&guard)
                .filter(|(_, v)| addr_of!(v) as usize != 0)
                .count()
        }
        #[inline(always)]
        fn remove_sync(&self, k: &K) -> bool {
            self.remove_sync(k)
        }
        #[inline(always)]
        fn len(&self) -> usize {
            self.len()
        }
    }

    impl<K, V, H> BenchmarkOperation<K, V, H> for TreeIndex<K, V>
    where
        K: 'static + Clone + Eq + Hash + Ord + Send + Sync,
        V: 'static + Clone + Send + Sync,
        H: 'static + BuildHasher + Send + Sync,
    {
        #[inline(always)]
        async fn insert_async(&self, k: K, v: V) -> bool {
            self.insert_async(k, v).await.is_ok()
        }
        #[allow(clippy::unused_async_trait_impl)]
        #[inline(always)]
        async fn read_async(&self, k: &K) -> bool {
            self.peek_with(k, |_, _| ()).is_some()
        }
        #[allow(clippy::unused_async_trait_impl)]
        #[inline(always)]
        async fn scan_async(&self) -> usize {
            let guard = Guard::new();
            self.iter(&guard)
                .filter(|(_, v)| addr_of!(v) as usize != 0)
                .count()
        }
        #[inline(always)]
        async fn remove_async(&self, k: &K) -> bool {
            self.remove_async(k).await
        }
        #[inline(always)]
        fn insert_sync(&self, k: K, v: V) -> bool {
            self.insert_sync(k, v).is_ok()
        }
        #[inline(always)]
        fn read_sync(&self, k: &K) -> bool {
            self.peek_with(k, |_, _| ()).is_some()
        }
        #[inline(always)]
        fn scan_sync(&self) -> usize {
            let guard = Guard::new();
            self.iter(&guard)
                .filter(|(_, v)| addr_of!(v) as usize != 0)
                .count()
        }
        #[inline(always)]
        fn remove_sync(&self, k: &K) -> bool {
            self.remove_sync(k)
        }
        #[inline(always)]
        fn len(&self) -> usize {
            self.len()
        }
    }

    pub const FULL_SCALE_SIZE: usize = 1024 * 1024 * 16;
    pub const FULL_SCALE_THREADS: &[usize] = &[1, 1, 1, 4, 4, 4, 16, 16, 16, 64, 64, 64];

    pub fn phases(
        size: usize,
        workers: usize,
    ) -> [(&'static str, Workload, usize, Option<usize>); 7] {
        let workload = Workload::new(size);
        let entries = size * workers;
        [
            ("insert-local", workload.insert_local(), 0, Some(entries)),
            ("scan", workload.scan(), 0, None),
            ("read-local", workload.read_local(), 0, None),
            ("remove-local", workload.remove_local(), 0, Some(0)),
            (
                "insert-local-remote",
                workload.insert_local().insert_remote(),
                0,
                Some(entries),
            ),
            ("mixed", workload.mixed(), entries, Some(entries)),
            (
                "remove-local-remote",
                workload.remove_local().remove_remote(),
                0,
                Some(0),
            ),
        ]
    }

    pub trait ConvertFromUsize {
        fn convert(from: usize) -> Self;
    }

    impl ConvertFromUsize for usize {
        #[inline(always)]
        fn convert(from: usize) -> usize {
            from
        }
    }

    impl ConvertFromUsize for String {
        #[inline(always)]
        fn convert(from: usize) -> String {
            from.to_string()
        }
    }
}

mod async_benchmarks {
    use std::collections::hash_map::RandomState;
    use std::hash::Hash;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::{Duration, Instant};

    use futures::future::join_all;
    use tokio::sync::Barrier;
    use tokio::task::spawn;

    use super::common::{
        BenchmarkOperation, ConvertFromUsize, FULL_SCALE_SIZE, FULL_SCALE_THREADS, Workload, phases,
    };
    use crate::{Guard, HashIndex, HashMap, TreeIndex};

    async fn perform<K, V, C>(
        num_tasks: usize,
        start_index: usize,
        container: &Arc<C>,
        workload: Workload,
    ) -> (Duration, usize)
    where
        K: 'static + Clone + ConvertFromUsize + Eq + Hash + Ord + Send + Sync,
        V: 'static + Clone + ConvertFromUsize + Send + Sync,
        C: 'static + BenchmarkOperation<K, V, RandomState>,
    {
        for _ in 0..64 {
            Guard::new().accelerate();
        }
        let total_ops = Arc::new(AtomicUsize::new(0));
        let mut task_handles = Vec::with_capacity(num_tasks);
        let barrier = Arc::new(Barrier::new(num_tasks + 1));
        for task_id in 0..num_tasks {
            let barrier = barrier.clone();
            let container = container.clone();
            let total_ops = total_ops.clone();
            task_handles.push(spawn(async move {
                let mut num_operations = 0;
                barrier.wait().await;
                if workload.scan {
                    num_operations += container.scan_async().await;
                }
                for i in 0..workload.size {
                    let remote_task_id = if num_tasks < 2 {
                        0
                    } else {
                        (task_id + 1 + i % (num_tasks - 1)) % num_tasks
                    };
                    assert!(num_tasks < 2 || task_id != remote_task_id);
                    if workload.insert_local {
                        let local_index = task_id * workload.size + i + start_index;
                        let result = container
                            .insert_async(K::convert(local_index), V::convert(i))
                            .await;
                        assert!(result || workload.has_remote_op());
                        num_operations += 1;
                    }
                    if workload.insert_remote {
                        let remote_index = remote_task_id * workload.size + i + start_index;
                        container
                            .insert_async(K::convert(remote_index), V::convert(i))
                            .await;
                        num_operations += 1;
                    }
                    if workload.read_local {
                        let local_index = task_id * workload.size + i + start_index;
                        let result = container.read_async(&K::convert(local_index)).await;
                        assert!(result || workload.has_remote_op());
                        num_operations += 1;
                    }
                    if workload.read_remote {
                        let remote_index = remote_task_id * workload.size + i + start_index;
                        container.read_async(&K::convert(remote_index)).await;
                        num_operations += 1;
                    }
                    if workload.remove_local {
                        let local_index = task_id * workload.size + i + start_index;
                        let result = container.remove_async(&K::convert(local_index)).await;
                        assert!(result || workload.has_remote_op());
                        num_operations += 1;
                    }
                    if workload.remove_remote {
                        let remote_index = remote_task_id * workload.size + i + start_index;
                        container.remove_async(&K::convert(remote_index)).await;
                        num_operations += 1;
                    }
                }
                barrier.wait().await;
                total_ops.fetch_add(num_operations, Relaxed);
            }));
        }

        barrier.wait().await;
        let start_time = Instant::now();
        barrier.wait().await;
        let end_time = Instant::now();

        for r in join_all(task_handles).await {
            assert!(r.is_ok());
        }

        (
            end_time.saturating_duration_since(start_time),
            total_ops.load(Relaxed),
        )
    }

    async fn benchmark<T, C>(name: &str, size: usize, workers: &[usize])
    where
        T: 'static + ConvertFromUsize + Clone + Hash + Ord + Send + Sync,
        C: BenchmarkOperation<T, T, RandomState> + Default,
    {
        for &num_tasks in workers {
            let container = Arc::new(C::default());
            for (phase, workload, start, expected_len) in phases(size, num_tasks) {
                let (duration, total_ops) = perform(num_tasks, start, &container, workload).await;
                println!("{name}-{phase}-async: {num_tasks}, {duration:?}, {total_ops}");
                if let Some(expected) = expected_len {
                    assert_eq!(container.len(), expected);
                }
            }
        }
    }

    async fn run<T>(size: usize, workers: &[usize])
    where
        T: 'static + ConvertFromUsize + Clone + Hash + Ord + Send + Sync,
    {
        benchmark::<T, HashMap<T, T>>("hashmap", size, workers).await;
        benchmark::<T, HashIndex<T, T>>("hashindex", size, workers).await;
        benchmark::<T, TreeIndex<T, T>>("treeindex", size, workers).await;
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn benchmarks_async() {
        run::<usize>(65536, &[4, 8]).await;
    }

    #[ignore = "too long"]
    #[tokio::test(flavor = "multi_thread", worker_threads = 128)]
    async fn full_scale_benchmarks_async() {
        run::<usize>(FULL_SCALE_SIZE, FULL_SCALE_THREADS).await;
    }
}

mod sync_benchmarks {
    use std::collections::hash_map::RandomState;
    use std::hash::Hash;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::common::{
        BenchmarkOperation, ConvertFromUsize, FULL_SCALE_SIZE, FULL_SCALE_THREADS, Workload, phases,
    };
    use crate::{Guard, HashIndex, HashMap, TreeIndex};

    fn perform<K, V, C>(
        num_threads: usize,
        start_index: usize,
        container: &Arc<C>,
        workload: Workload,
    ) -> (Duration, usize)
    where
        K: 'static + Clone + ConvertFromUsize + Eq + Hash + Ord + Send + Sync,
        V: 'static + Clone + ConvertFromUsize + Send + Sync,
        C: BenchmarkOperation<K, V, RandomState> + 'static + Send + Sync,
    {
        for _ in 0..64 {
            Guard::new().accelerate();
        }
        let barrier = Arc::new(Barrier::new(num_threads + 1));
        let total_ops = Arc::new(AtomicUsize::new(0));
        let mut thread_handles = Vec::with_capacity(num_threads);
        for thread_id in 0..num_threads {
            let container = container.clone();
            let barrier = barrier.clone();
            let total_ops = total_ops.clone();
            thread_handles.push(thread::spawn(move || {
                let mut num_operations = 0;
                barrier.wait();
                if workload.scan {
                    num_operations += container.scan_sync();
                }
                for i in 0..workload.size {
                    let remote_thread_id = if num_threads < 2 {
                        0
                    } else {
                        (thread_id + 1 + i % (num_threads - 1)) % num_threads
                    };
                    assert!(num_threads < 2 || thread_id != remote_thread_id);
                    if workload.insert_local {
                        let local_index = thread_id * workload.size + i + start_index;
                        let result = container.insert_sync(K::convert(local_index), V::convert(i));
                        assert!(result || workload.has_remote_op());
                        num_operations += 1;
                    }
                    if workload.insert_remote {
                        let remote_index = remote_thread_id * workload.size + i + start_index;
                        container.insert_sync(K::convert(remote_index), V::convert(i));
                        num_operations += 1;
                    }
                    if workload.read_local {
                        let local_index = thread_id * workload.size + i + start_index;
                        let result = container.read_sync(&K::convert(local_index));
                        assert!(result || workload.has_remote_op());
                        num_operations += 1;
                    }
                    if workload.read_remote {
                        let remote_index = remote_thread_id * workload.size + i + start_index;
                        container.read_sync(&K::convert(remote_index));
                        num_operations += 1;
                    }
                    if workload.remove_local {
                        let local_index = thread_id * workload.size + i + start_index;
                        let result = container.remove_sync(&K::convert(local_index));
                        assert!(result || workload.has_remote_op());
                        num_operations += 1;
                    }
                    if workload.remove_remote {
                        let remote_index = remote_thread_id * workload.size + i + start_index;
                        container.remove_sync(&K::convert(remote_index));
                        num_operations += 1;
                    }
                }
                barrier.wait();
                total_ops.fetch_add(num_operations, Relaxed);
            }));
        }
        barrier.wait();
        let start_time = Instant::now();
        barrier.wait();
        let end_time = Instant::now();
        for handle in thread_handles {
            handle.join().unwrap();
        }
        (
            end_time.saturating_duration_since(start_time),
            total_ops.load(Relaxed),
        )
    }

    fn benchmark<T, C>(name: &str, size: usize, workers: &[usize])
    where
        T: 'static + ConvertFromUsize + Clone + Hash + Ord + Send + Sync,
        C: BenchmarkOperation<T, T, RandomState> + Default,
    {
        for &num_threads in workers {
            let container = Arc::new(C::default());
            for (phase, workload, start, expected_len) in phases(size, num_threads) {
                let (duration, total_ops) = perform(num_threads, start, &container, workload);
                println!("{name}-{phase}-sync: {num_threads}, {duration:?}, {total_ops}");
                if let Some(expected) = expected_len {
                    assert_eq!(container.len(), expected);
                }
            }
        }
    }

    fn run<T>(size: usize, workers: &[usize])
    where
        T: 'static + ConvertFromUsize + Clone + Hash + Ord + Send + Sync,
    {
        benchmark::<T, HashMap<T, T>>("hashmap", size, workers);
        benchmark::<T, HashIndex<T, T>>("hashindex", size, workers);
        benchmark::<T, TreeIndex<T, T>>("treeindex", size, workers);
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn benchmarks_sync() {
        run::<usize>(65536, &[4, 8]);
    }

    #[ignore = "too long"]
    #[test]
    fn full_scale_benchmarks_sync() {
        run::<usize>(FULL_SCALE_SIZE, FULL_SCALE_THREADS);
    }
}
