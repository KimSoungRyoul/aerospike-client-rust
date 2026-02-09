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

use aerospike::{
    BatchPolicy, BatchReadPolicy, BatchWritePolicy, Bin, Key, ReadPolicy, RecordExistsAction,
    Value, WritePolicy,
};
use rand::rngs::StdRng;

use crate::{db_object_spec::DBObjectSpec, workers::Workload};

#[derive(Debug, Clone)]
pub struct Args {
    pub n_bins: usize,
    pub bin_name_base: String,
    pub object_specs: Vec<DBObjectSpec>,
    pub batch_size: usize,
    pub batch_read_policy: BatchReadPolicy,
    pub batch_write_policy: BatchWritePolicy,
    pub batch_policy: BatchPolicy,
    pub write_policy: WritePolicy,
    pub read_policy: ReadPolicy,
    pub pipeline_depth: usize,
    pub max_concurrent: usize,
    pub acquire_timeout_secs: u64,
}

#[derive(Debug, Default)]
pub struct ArgBuilder {
    n_bins: Option<usize>,
    bin_name_base: Option<String>,
    object_specs: Option<Vec<DBObjectSpec>>,
    batch_size: Option<usize>,
    workload: Option<Workload>,
    pipeline_depth: Option<usize>,
    max_concurrent: Option<usize>,
    acquire_timeout_secs: Option<u64>,
}

impl ArgBuilder {
    pub fn bin_name_base(mut self, bin_name_base: String) -> Self {
        self.bin_name_base = Some(bin_name_base);
        self
    }

    pub fn n_bins(mut self, bins: usize) -> Self {
        self.n_bins = Some(bins);
        self
    }

    pub fn object_specs(mut self, object_specs: Vec<DBObjectSpec>) -> Self {
        self.object_specs = Some(object_specs);
        self
    }
    pub fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = Some(batch_size);
        self
    }

    pub fn workload(mut self, workload: Workload) -> Self {
        self.workload = Some(workload);
        self
    }

    pub fn pipeline_depth(mut self, pipeline_depth: usize) -> Self {
        self.pipeline_depth = Some(pipeline_depth);
        self
    }

    pub fn max_concurrent(mut self, max_concurrent: usize) -> Self {
        self.max_concurrent = Some(max_concurrent);
        self
    }

    pub fn acquire_timeout_secs(mut self, acquire_timeout_secs: u64) -> Self {
        self.acquire_timeout_secs = Some(acquire_timeout_secs);
        self
    }

    pub fn build(self) -> Result<Args, String> {
        let n_bins = self.n_bins.unwrap_or(1);
        let bin_name_base = self.bin_name_base.unwrap_or_else(|| "testBin".to_string());
        let object_specs = self
            .object_specs
            .unwrap_or_else(|| vec![DBObjectSpec::default()]);
        // Batch size must be 1 for I and RMU; RU/RR may use batch.
        let batch_size = match self.workload {
            Some(Workload::Initialize) | Some(Workload::ReadModUpdate) => 1,
            _ => self.batch_size.unwrap_or(1),
        };
        let write_policy = WritePolicy::default();
        let read_policy = ReadPolicy::default();
        let batch_policy = BatchPolicy::default();
        let batch_read_policy = BatchReadPolicy::default();
        let mut batch_write_policy = BatchWritePolicy::default();

        if let Some(Workload::ReadReplace { .. }) = self.workload {
            batch_write_policy.record_exists_action = RecordExistsAction::Replace;
        }

        Ok(Args {
            n_bins,
            bin_name_base,
            object_specs,
            batch_size,
            batch_policy,
            batch_read_policy,
            batch_write_policy,
            write_policy,
            read_policy,
            pipeline_depth: self.pipeline_depth.unwrap_or(1),
            max_concurrent: self.max_concurrent.unwrap_or(0),
            acquire_timeout_secs: self.acquire_timeout_secs.unwrap_or(30),
        })
    }
}

impl Args {
    pub fn builder() -> ArgBuilder {
        ArgBuilder::default()
    }

    pub fn build_bins(&self, key: &Key, rng: &mut StdRng, bin_opted: Option<usize>) -> Vec<Bin> {
        let num_bins = bin_opted.unwrap_or(self.n_bins);
        let mut bins = Vec::with_capacity(num_bins);
        let n_specs = self.object_specs.len();
        let seed = match key.user_key.as_ref() {
            Some(Value::Int(k)) => Some(*k),
            _ => None,
        };
        for i in 0..num_bins {
            let spec = &self.object_specs[i % n_specs];
            let value = if i == 0 {
                spec.gen_value(rng, seed)
            } else {
                spec.gen_value(rng, None)
            };
            let name = format!("{}_{}", self.bin_name_base, i + 1);
            bins.push(Bin::new(name, value));
        }
        bins
    }
}
