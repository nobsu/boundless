// Copyright 2025 RISC Zero, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Backup broadcast module for multi-RPC transaction broadcasting
//! 
//! This module provides functionality to broadcast transactions to multiple backup RPC endpoints
//! asynchronously before the main transaction broadcast. This helps ensure transaction delivery
//! even if the primary RPC fails.
//! 
//! # Environment Variables
//! 
//! - `BACKUP_RPC_URLS`: Comma-separated list of backup RPC URLs
//!   Example: `https://rpc1.example.com,https://rpc2.example.com,https://rpc3.example.com`
//! 
//! # Usage
//! 
//! ```rust
//! use backup_broadcast::backup_broadcast_transaction;
//! 
//! // This function will asynchronously broadcast to all backup RPCs
//! backup_broadcast_transaction(&transaction_data, nonce).await;
//! ```

use std::{sync::Arc, time::Duration};
use alloy::{
    network::TransactionBuilder,
    primitives::{Address, Bytes},
    providers::{Provider, ProviderBuilder},
    rpc::types::TransactionRequest,
};
use anyhow::{Context, Result};
use tokio::time::timeout;

/// Configuration for backup broadcasting
#[derive(Debug, Clone)]
pub struct BackupBroadcastConfig {
    /// List of backup RPC URLs
    pub rpc_urls: Vec<String>,
    /// Timeout for each backup broadcast attempt
    pub timeout_duration: Duration,
    /// Maximum concurrent broadcasts
    pub max_concurrent: usize,
}

impl Default for BackupBroadcastConfig {
    fn default() -> Self {
        Self {
            rpc_urls: Vec::new(),
            timeout_duration: Duration::from_secs(5),
            max_concurrent: 5,
        }
    }
}

impl BackupBroadcastConfig {
    /// Load configuration from environment variables
    pub fn from_env() -> Self {
        let rpc_urls = std::env::var("BACKUP_RPC_URLS")
            .unwrap_or_default()
            .split(',')
            .filter_map(|url| {
                let trimmed = url.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_string())
                }
            })
            .collect();

        let timeout_duration = std::env::var("BACKUP_BROADCAST_TIMEOUT")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(10));

        let max_concurrent = std::env::var("BACKUP_MAX_CONCURRENT")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(5);

        Self {
            rpc_urls,
            timeout_duration,
            max_concurrent,
        }
    }

    /// Check if backup broadcasting is enabled
    pub fn is_enabled(&self) -> bool {
        !self.rpc_urls.is_empty()
    }
}

/// Backup broadcast a transaction to multiple RPC endpoints asynchronously
/// 
/// This function will spawn background tasks to broadcast the transaction to all configured
/// backup RPC endpoints. It does not block the caller and returns immediately.
/// 
/// # Arguments
/// 
/// * `to` - The target contract address
/// * `data` - The transaction calldata
/// * `from` - The sender address
/// * `nonce` - The transaction nonce
/// * `max_fee_per_gas` - Maximum fee per gas
/// * `max_priority_fee_per_gas` - Maximum priority fee per gas
/// * `gas_limit` - Gas limit for the transaction
pub async fn backup_broadcast_transaction(
    to: Address,
    data: Bytes,
    from: Address,
    nonce: u64,
    max_fee_per_gas: Option<u128>,
    max_priority_fee_per_gas: Option<u128>,
    gas_limit: Option<u64>,
) {
    let config = BackupBroadcastConfig::from_env();
    
    if !config.is_enabled() {
        tracing::debug!("Backup broadcasting disabled - no backup RPC URLs configured");
        return;
    }

    tracing::info!(
        "Starting backup broadcast to {} RPC endpoints for transaction nonce {}",
        config.rpc_urls.len(),
        nonce
    );

    // Create transaction request
    let mut tx_request = TransactionRequest::default()
        .to(to)
        .input(data.clone().into())
        .from(from)
        .nonce(nonce);

    if let Some(gas) = gas_limit {
        tx_request = tx_request.with_gas_limit(gas);
    }

    if let Some(max_fee) = max_fee_per_gas {
        tx_request = tx_request.max_fee_per_gas(max_fee);
    }

    if let Some(priority_fee) = max_priority_fee_per_gas {
        tx_request = tx_request.max_priority_fee_per_gas(priority_fee);
    }

    // Spawn background task for backup broadcasting
    let urls = config.rpc_urls.clone();
    let timeout_duration = config.timeout_duration;
    
    tokio::spawn(async move {
        tracing::info!("Backup broadcast task started for nonce {}", nonce);
        
        // Create semaphore to limit concurrent requests
        let semaphore = Arc::new(tokio::sync::Semaphore::new(config.max_concurrent));
        let mut handles = Vec::new();

        for (index, rpc_url) in urls.iter().enumerate() {
            let rpc_url = rpc_url.clone();
            let tx_request = tx_request.clone();
            let semaphore = Arc::clone(&semaphore);
            let timeout_duration = timeout_duration;
            
            let handle = tokio::spawn(async move {
                // Acquire semaphore permit
                let _permit = semaphore.acquire().await.unwrap();
                
                tracing::info!(
                    "Backup broadcast #{} starting to RPC: {} (nonce: {})",
                    index + 1,
                    rpc_url,
                    nonce
                );

                let result = timeout(
                    timeout_duration,
                    broadcast_to_single_rpc(rpc_url.clone(), tx_request, nonce)
                ).await;

                match result {
                    Ok(Ok(tx_hash)) => {
                        tracing::info!(
                            "Backup broadcast #{} SUCCESS to RPC: {} (nonce: {}, tx_hash: {})",
                            index + 1,
                            rpc_url,
                            nonce,
                            tx_hash
                        );
                    }
                    Ok(Err(e)) => {
                        tracing::error!(
                            "Backup broadcast #{} FAILED to RPC: {} (nonce: {}): {}",
                            index + 1,
                            rpc_url,
                            nonce,
                            e
                        );
                    }
                    Err(_) => {
                        tracing::warn!(
                            "Backup broadcast #{} TIMEOUT to RPC: {} (nonce: {}) after {:?}",
                            index + 1,
                            rpc_url,
                            nonce,
                            timeout_duration
                        );
                    }
                }
            });
            
            handles.push(handle);
        }

        // Wait for all broadcasts to complete
        for handle in handles {
            let _ = handle.await;
        }

        tracing::info!("All backup broadcasts completed for nonce {}", nonce);
    });
}

/// Broadcast transaction to a single RPC endpoint
async fn broadcast_to_single_rpc(
    rpc_url: String,
    tx_request: TransactionRequest,
    nonce: u64,
) -> Result<String> {
    tracing::debug!("Connecting to backup RPC: {} (nonce: {})", rpc_url, nonce);
    
    // Create provider for this RPC
    let provider = ProviderBuilder::new()
        .connect(&rpc_url)
        .await
        .map_err(|e| {
            tracing::error!("Failed to connect to backup RPC: {} (nonce: {}) - {}", rpc_url, nonce, e);
            e
        })?;

    tracing::debug!("Connected to backup RPC: {} (nonce: {})", rpc_url, nonce);

    // Send the transaction
    let pending_tx = provider
        .send_transaction(tx_request)
        .await
        .map_err(|e| {
            tracing::error!("Failed to send transaction to backup RPC: {} (nonce: {}) - error:{}", rpc_url, nonce, e);
            e
        })?;

    let tx_hash = format!("{:?}", pending_tx.tx_hash());
    
    tracing::debug!(
        "Transaction sent to backup RPC: {} (nonce: {}, tx_hash: {})",
        rpc_url,
        nonce,
        tx_hash
    );

    Ok(tx_hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backup_config_from_env() {
        // Test empty environment
        std::env::remove_var("BACKUP_RPC_URLS");
        let config = BackupBroadcastConfig::from_env();
        assert!(!config.is_enabled());
        assert_eq!(config.rpc_urls.len(), 0);

        // Test with URLs
        std::env::set_var("BACKUP_RPC_URLS", "https://rpc1.com,https://rpc2.com, https://rpc3.com ");
        let config = BackupBroadcastConfig::from_env();
        assert!(config.is_enabled());
        assert_eq!(config.rpc_urls.len(), 3);
        assert_eq!(config.rpc_urls[0], "https://rpc1.com");
        assert_eq!(config.rpc_urls[1], "https://rpc2.com");
        assert_eq!(config.rpc_urls[2], "https://rpc3.com");

        // Test with empty and whitespace URLs
        std::env::set_var("BACKUP_RPC_URLS", "https://rpc1.com,, ,https://rpc2.com");
        let config = BackupBroadcastConfig::from_env();
        assert_eq!(config.rpc_urls.len(), 2);
        assert_eq!(config.rpc_urls[0], "https://rpc1.com");
        assert_eq!(config.rpc_urls[1], "https://rpc2.com");

        // Clean up
        std::env::remove_var("BACKUP_RPC_URLS");
    }

    #[test]
    fn test_backup_config_timeout() {
        std::env::set_var("BACKUP_BROADCAST_TIMEOUT", "30");
        let config = BackupBroadcastConfig::from_env();
        assert_eq!(config.timeout_duration, Duration::from_secs(30));

        std::env::remove_var("BACKUP_BROADCAST_TIMEOUT");
        let config = BackupBroadcastConfig::from_env();
        assert_eq!(config.timeout_duration, Duration::from_secs(10));

        std::env::remove_var("BACKUP_BROADCAST_TIMEOUT");
    }

    #[test]
    fn test_backup_config_max_concurrent() {
        std::env::set_var("BACKUP_MAX_CONCURRENT", "10");
        let config = BackupBroadcastConfig::from_env();
        assert_eq!(config.max_concurrent, 10);

        std::env::remove_var("BACKUP_MAX_CONCURRENT");
        let config = BackupBroadcastConfig::from_env();
        assert_eq!(config.max_concurrent, 5);

        std::env::remove_var("BACKUP_MAX_CONCURRENT");
    }
}