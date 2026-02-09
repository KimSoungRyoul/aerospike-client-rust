// Copyright 2015-2018 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc::UnboundedSender, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;

use rand::rngs::StdRng;
use rand::Rng;
use rand::SeedableRng;

use aerospike::{Client, Key};

use crate::args::Args;
use crate::generator::KeyRangeGen;
use crate::percent::Percent;
use crate::stats::Histogram;
use crate::tasks::{InsertTask, ReadIncrementTask, ReadModUpdateTask, ReadUpdateTask, TaskType};

pub use crate::tasks::Status;

lazy_static! {
    // How frequently workers send stats to the collector
    pub static ref COLLECT_MS: Duration = Duration::from_millis(100);
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Workload {
    Initialize,
    ReadUpdate {
        read_pct: Percent,
        r_all_bin_pct: Percent,
        w_all_bin_pct: Percent,
    },
    ReadReplace {
        read_pct: Percent,
        r_all_bin_pct: Percent,
        w_all_bin_pct: Percent,
    },
    ReadModUpdate,
    ReadAndIncrement,
    ReadAndDecrement,
}

impl Workload {
    pub fn extract_read_workload_param(self) -> Option<(Percent, Percent, Percent)> {
        match self {
            Workload::ReadUpdate {
                read_pct,
                r_all_bin_pct,
                w_all_bin_pct,
            }
            | Workload::ReadReplace {
                read_pct,
                r_all_bin_pct,
                w_all_bin_pct,
            } => Some((read_pct, r_all_bin_pct, w_all_bin_pct)),
            _ => None,
        }
    }
}

impl FromStr for Workload {
    type Err = String;

    fn from_str(s: &str) -> Result<Workload, String> {
        let mut parts = s.split(',');
        match parts.next() {
            Some("RU") => {
                let read_pct = Percent::from_str(parts.next().unwrap_or("100"))?;
                let r_all_bin_pct = Percent::from_str(parts.next().unwrap_or("0"))?;
                let w_all_bin_pct = Percent::from_str(parts.next().unwrap_or("0"))?;
                if parts.next().is_some() {
                    return Err(String::from("Extra parameter(s) not allowed for RU"));
                }
                Ok(Workload::ReadUpdate {
                    read_pct,
                    r_all_bin_pct,
                    w_all_bin_pct,
                })
            }
            Some("RR") => {
                let read_pct = Percent::from_str(parts.next().unwrap_or("100"))?;
                let r_all_bin_pct = Percent::from_str(parts.next().unwrap_or("0"))?;
                let w_all_bin_pct = Percent::from_str(parts.next().unwrap_or("0"))?;
                if parts.next().is_some() {
                    return Err(String::from("Extra parameter(s) not allowed for RR"));
                }
                Ok(Workload::ReadReplace {
                    read_pct,
                    r_all_bin_pct,
                    w_all_bin_pct,
                })
            }
            Some("I") => {
                if parts.next().is_some() {
                    return Err(String::from("Extra parameter(s) not allowed for I"));
                }
                Ok(Workload::Initialize)
            }
            Some("RMU") => {
                if parts.next().is_some() {
                    return Err(String::from("Extra parameter(s) not allowed for RMU"));
                }
                Ok(Workload::ReadModUpdate)
            }
            Some("RMI") => {
                if parts.next().is_some() {
                    return Err(String::from("Extra parameter(s) not allowed for RMI"));
                }
                Ok(Workload::ReadAndIncrement)
            }
            Some("RMD") => {
                if parts.next().is_some() {
                    return Err(String::from("Extra parameter(s) not allowed for RMD"));
                }
                Ok(Workload::ReadAndDecrement)
            }
            _ => Err(String::from("Invalid workload definition")),
        }
    }
}

pub struct Worker {
    histogram: Histogram,
    collector: UnboundedSender<Histogram>,
    task: Option<TaskType>,
    rng: StdRng,
    batch_size: usize,
    semaphore: Option<Arc<Semaphore>>,
    args: Arc<Args>,
}

impl Worker {
    pub fn for_workload(
        workload: Workload,
        client: Arc<Client>,
        sender: UnboundedSender<Histogram>,
        args: Arc<Args>,
        semaphore: Option<Arc<Semaphore>>,
    ) -> Self {
        let batch_size = args.batch_size;
        let task = match workload {
            Workload::Initialize => TaskType::Insert(InsertTask::new(client, args.clone())),
            Workload::ReadModUpdate => {
                TaskType::ReadModifyUpdate(ReadModUpdateTask::new(client, args.clone()))
            }
            Workload::ReadAndIncrement => {
                TaskType::ReadIncrement(ReadIncrementTask::new(client, args.clone(), 1))
            }
            Workload::ReadAndDecrement => {
                TaskType::ReadIncrement(ReadIncrementTask::new(client, args.clone(), -1))
            }
            _ => {
                let (read_pct, r_all_bin_pct, w_all_bin_pct) = workload
                    .extract_read_workload_param()
                    .expect("RU or RR workload params");
                TaskType::ReadUpdate(ReadUpdateTask::new(
                    client,
                    read_pct,
                    r_all_bin_pct,
                    w_all_bin_pct,
                    args.clone(),
                ))
            }
        };
        Worker {
            histogram: Histogram::new(),
            collector: sender,
            task: Some(task),
            rng: StdRng::from_entropy(),
            batch_size,
            semaphore,
            args,
        }
    }

    pub async fn run(&mut self, key_range: KeyRangeGen) {
        let depth = self.args.pipeline_depth.max(1);
        if depth <= 1 {
            self.run_sequential(key_range).await;
        } else {
            self.run_pipelined(key_range).await;
        }
    }

    async fn run_sequential(&mut self, mut key_range: KeyRangeGen) {
        let mut last_collection = Instant::now();
        let task = self.task.take().expect("task present");
        let acquire_timeout = Duration::from_secs(self.args.acquire_timeout_secs);

        loop {
            let batch: Vec<Key> = key_range.by_ref().take(self.batch_size).collect();
            if batch.is_empty() {
                break;
            }

            let permit = if let Some(ref sem) = self.semaphore {
                match timeout(acquire_timeout, sem.clone().acquire_owned()).await {
                    Ok(Ok(p)) => Some(p),
                    Ok(Err(_)) => break,
                    Err(_) => {
                        self.histogram.add(Duration::ZERO, Status::Timeout);
                        continue;
                    }
                }
            } else {
                None
            };

            let now = Instant::now();
            let status = task.execute(&batch, &mut self.rng).await;
            // Release permit only when we hold one (no side effect when permit is None)
            if let Some(p) = permit {
                drop(p);
            }
            self.histogram.add(now.elapsed(), status);
            if last_collection.elapsed() > *COLLECT_MS {
                self.collect();
                last_collection = Instant::now();
            }
        }
        self.collect();
    }

    async fn run_pipelined(&mut self, mut key_range: KeyRangeGen) {
        let task = self
            .task
            .take()
            .expect("run once");
        let task = Arc::new(task);
        let depth = self.args.pipeline_depth;
        let batch_size = self.batch_size;
        let semaphore = self.semaphore.clone();
        let acquire_timeout = Duration::from_secs(self.args.acquire_timeout_secs);
        let mut last_collection = Instant::now();
        let mut in_flight = JoinSet::new();

        loop {
            while in_flight.len() < depth {
                let batch: Vec<Key> = key_range.by_ref().take(batch_size).collect();
                if batch.is_empty() {
                    break;
                }

                let permit = if let Some(ref sem) = semaphore {
                    match timeout(acquire_timeout, sem.clone().acquire_owned()).await {
                        Ok(Ok(p)) => Some(p),
                        Ok(Err(_)) => break,
                        Err(_) => {
                            self.histogram.add(Duration::ZERO, Status::Timeout);
                            continue;
                        }
                    }
                } else {
                    None
                };

                let seed = self.rng.gen::<u64>();
                let task = Arc::clone(&task);
                in_flight.spawn(async move {
                    let _permit = permit;
                    let start = Instant::now();
                    let mut rng = StdRng::seed_from_u64(seed);
                    let status = task.execute(&batch, &mut rng).await;
                    (start.elapsed(), status)
                });
            }

            if in_flight.is_empty() {
                break;
            }

            if let Some(Ok((elapsed, status))) = in_flight.join_next().await {
                self.histogram.add(elapsed, status);
                if last_collection.elapsed() > *COLLECT_MS {
                    self.collect();
                    last_collection = Instant::now();
                }
            }
        }

        while let Some(Ok((elapsed, status))) = in_flight.join_next().await {
            self.histogram.add(elapsed, status);
            if last_collection.elapsed() > *COLLECT_MS {
                self.collect();
                last_collection = Instant::now();
            }
        }
        self.collect();
    }

    fn collect(&mut self) {
        let _ = self.collector.send(self.histogram);
        self.histogram.reset();
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_workload_from_str() {
        assert_eq!(Workload::from_str("I"), Ok(Workload::Initialize));
        assert_eq!(
            Workload::from_str("RU"),
            Ok(Workload::ReadUpdate {
                read_pct: Percent::new(100),
                r_all_bin_pct: Percent::new(0),
                w_all_bin_pct: Percent::new(0)
            })
        );
        assert_eq!(
            Workload::from_str("RU,50"),
            Ok(Workload::ReadUpdate {
                read_pct: Percent::new(50),
                r_all_bin_pct: Percent::new(0),
                w_all_bin_pct: Percent::new(0)
            })
        );
        assert_eq!(
            Workload::from_str("RR"),
            Ok(Workload::ReadReplace {
                read_pct: Percent::new(100),
                r_all_bin_pct: Percent::new(0),
                w_all_bin_pct: Percent::new(0)
            })
        );
    }
}
