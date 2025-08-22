use super::{FragmentMetadata, FragmentStatus};
use crate::error::Result;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Schedules fragment execution across available workers
pub struct FragmentScheduler {
    queue: Arc<Mutex<VecDeque<String>>>, // Fragment IDs
    max_concurrent: usize,
}

impl FragmentScheduler {
    pub fn new(max_concurrent: usize) -> Self {
        Self {
            queue: Arc::new(Mutex::new(VecDeque::new())),
            max_concurrent,
        }
    }
    
    /// Add fragment to execution queue
    pub async fn schedule_fragment(&self, fragment_id: String) -> Result<()> {
        let mut queue = self.queue.lock().await;
        queue.push_back(fragment_id);
        Ok(())
    }
    
    /// Get next fragment to execute
    pub async fn get_next_fragment(&self) -> Option<String> {
        let mut queue = self.queue.lock().await;
        queue.pop_front()
    }
    
    /// Get queue size
    pub async fn queue_size(&self) -> usize {
        let queue = self.queue.lock().await;
        queue.len()
    }
}