// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The lake contract (`lake_contract`) against [`MemLake`].

#[macro_use]
mod lake_contract;

use cdcell::lake::mem::MemLake;

async fn mem() -> (MemLake, String) {
    (MemLake::new(), "app".to_string())
}

lake_contract_suite!(mem());
