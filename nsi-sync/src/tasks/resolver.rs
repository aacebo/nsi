use crate::{
    chan::{AsyncSender, Sender},
    tasks::TaskResult,
};

use super::{TaskError, TaskId};

///
/// ## TaskResolver
/// a mutable reference to a Task with helpers to
/// send a result or error
///
pub struct TaskResolver<T: Send + 'static> {
    id: TaskId,
    completed: bool,
    sender: Box<dyn Sender<Item = TaskResult<T>>>,
}

impl<T: Send + 'static> TaskResolver<T> {
    pub fn new<S: Sender<Item = TaskResult<T>>>(id: TaskId, sender: S) -> Self {
        Self {
            id,
            sender: Box::new(sender),
            completed: false,
        }
    }

    pub fn id(&self) -> TaskId {
        self.id
    }

    pub fn is_complete(&self) -> bool {
        self.completed
    }

    pub fn ok(&mut self, value: T) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send(TaskResult::Ok(value))
            .map_err(TaskError::from)
    }

    pub fn error<Err: ToString>(&mut self, error: Err) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send(TaskResult::Err(TaskError::Custom(error.to_string())))
            .map_err(TaskError::from)
    }

    pub fn cancel(&mut self) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send(TaskResult::Cancelled)
            .map_err(TaskError::from)
    }
}

impl<T: Send + 'static> TaskResolver<T> {
    pub async fn ok_async(&mut self, value: T) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send_async(TaskResult::Ok(value))
            .await
            .map_err(TaskError::from)
    }

    pub async fn error_async<Err: ToString>(&mut self, error: Err) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send_async(TaskResult::Err(TaskError::Custom(error.to_string())))
            .await
            .map_err(TaskError::from)
    }

    pub async fn cancel_async(&mut self) -> Result<(), TaskError> {
        self.completed = true;
        self.sender
            .send_async(TaskResult::Cancelled)
            .await
            .map_err(TaskError::from)
    }
}
