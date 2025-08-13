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
use alloy::rpc::types::Log;
use hex;
use std::collections::HashMap;
use std::fs;
use std::{io::Read, time::Duration};

use alloy::consensus::{Transaction as AlloyTransaction, TxEnvelope};
use alloy::eips::eip2718::Decodable2718;
use alloy::{
    network::Ethereum,
    primitives::{Bloom, BloomInput},
    providers::Provider,
    rpc::types::Filter,
    sol,
    sol_types::SolEvent,
};
use alloy_primitives::{Address, BlockHash, LogData, TxHash, B256, U256};
use anyhow::{Context, Result};
use boundless_market::{
    contracts::{
        boundless_market::BoundlessMarketService, IBoundlessMarket, RequestId, RequestStatus,
    },
    order_stream_client::OrderStreamClient,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use tokio_util::sync::CancellationToken;

use crate::market_monitor::MarketMonitorErr;
use crate::{
    chain_monitor::ChainMonitorService,
    db::{DbError, DbObj},
    errors::{impl_coded_debug, CodedError},
    task::{RetryRes, RetryTask, SupervisorErr},
    FulfillmentType, OrderRequest, OrderStateChange,
};
use thiserror::Error;
use tracing::{debug, error, info};
use url::Url;

const BLOCK_TIME_SAMPLE_SIZE: u64 = 10;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TxsPayload {
    pub payload_id: String,
    pub index: u64,
    pub diff: TxsDiff,
    pub metadata: TxsMetadata,
}
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TxsDiff {
    pub state_root: String,
    pub receipts_root: String,
    pub logs_bloom: String,
    pub gas_used: String,
    pub block_hash: String,
    pub transactions: Vec<String>, // RLP encoded transaction strings
    pub withdrawals: Vec<serde_json::Value>,
    pub withdrawals_root: String,
}
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TxsMetadata {
    pub block_number: u64,
    pub new_account_balances: HashMap<String, String>,
    pub receipts: HashMap<String, TxsReceipt>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TxsReceipt {
    #[serde(rename = "Eip1559")]
    pub eip1559: Option<TxsReceiptData>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TxsReceiptData {
    #[serde(rename = "cumulativeGasUsed")]
    pub cumulative_gas_used: String,
    pub logs: Vec<TxsLog>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TxsLog {
    pub address: String,
    pub data: String,
    pub topics: Vec<String>,
}
#[derive(Error)]
pub enum FbMarketMonitorErr {
    #[error("{code} Event polling failed: {0:?}", code = self.code())]
    EventPollingErr(anyhow::Error),

    #[error("{code} Log processing failed: {0:?}", code = self.code())]
    LogProcessingFailed(anyhow::Error),

    #[error("{code} Unexpected error: {0:?}", code = self.code())]
    UnexpectedErr(#[from] anyhow::Error),

    #[error("{code} Receiver dropped", code = self.code())]
    ReceiverDropped,
}

impl CodedError for FbMarketMonitorErr {
    fn code(&self) -> &str {
        match self {
            FbMarketMonitorErr::EventPollingErr(_) => "[B-MM-501]",
            FbMarketMonitorErr::LogProcessingFailed(_) => "[B-MM-502]",
            FbMarketMonitorErr::UnexpectedErr(_) => "[B-MM-500]",
            FbMarketMonitorErr::ReceiverDropped => "[B-MM-502]",
        }
    }
}

impl_coded_debug!(FbMarketMonitorErr);

pub struct FbMarketMonitor<P> {
    lookback_blocks: u64,
    market_addr: Address,
    provider: Arc<P>,
    db: DbObj,
    chain_monitor: Arc<ChainMonitorService<P>>,
    prover_addr: Address,
    order_stream: Option<OrderStreamClient>,
    new_order_tx: mpsc::Sender<Box<OrderRequest>>,
    order_state_tx: broadcast::Sender<OrderStateChange>,
}

sol! {
    #[sol(rpc)]
    interface IERC1271 {
        function isValidSignature(bytes32 hash, bytes memory signature) external view returns (bytes4 magicValue);
    }
}

const ERC1271_MAGIC_VALUE: [u8; 4] = [0x16, 0x26, 0xba, 0x7e];

impl<P> FbMarketMonitor<P>
where
    P: Provider<Ethereum> + 'static + Clone,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lookback_blocks: u64,
        market_addr: Address,
        provider: Arc<P>,
        db: DbObj,
        chain_monitor: Arc<ChainMonitorService<P>>,
        prover_addr: Address,
        order_stream: Option<OrderStreamClient>,
        new_order_tx: mpsc::Sender<Box<OrderRequest>>,
        order_state_tx: broadcast::Sender<OrderStateChange>,
    ) -> Self {
        Self {
            lookback_blocks,
            market_addr,
            provider,
            db,
            chain_monitor,
            prover_addr,
            order_stream,
            new_order_tx,
            order_state_tx,
        }
    }

    fn try_parse_message(bytes: &[u8]) -> Result<String> {
        // First try to parse as UTF-8 text
        if let Ok(text) = String::from_utf8(bytes.to_vec()) {
            if text.trim_start().starts_with("{") {
                return Ok(text);
            }
        }

        // If that fails, try Brotli decompression
        let mut decompressor = brotli::Decompressor::new(bytes, 4096);
        let mut decompressed = Vec::new();
        decompressor.read_to_end(&mut decompressed)?;

        let text = String::from_utf8(decompressed)?;
        Ok(text)
    }

    /// Parse a hex string to Bloom filter
    fn parse_bloom(hex_str: &str) -> Result<Bloom> {
        let hex_str = hex_str.strip_prefix("0x").unwrap_or(hex_str);
        let bytes = hex::decode(hex_str)?;
        if bytes.len() != 256 {
            anyhow::bail!("Invalid bloom filter length: expected 256 bytes, got {}", bytes.len());
        }

        let mut bloom_bytes = [0u8; 256];
        bloom_bytes.copy_from_slice(&bytes);
        Ok(Bloom::from(bloom_bytes))
    }

    /// Check if an address is present in the bloom filter
    fn is_address_in_bloom(bloom: &Bloom, address: &str) -> Result<bool> {
        let address_str = address.strip_prefix("0x").unwrap_or(address);
        let address_bytes = hex::decode(address_str)?;
        if address_bytes.len() != 20 {
            anyhow::bail!("Invalid address length");
        }

        let mut addr_bytes = [0u8; 20];
        addr_bytes.copy_from_slice(&address_bytes);
        let addr = Address::from(addr_bytes);

        Ok(bloom.contains_input(BloomInput::Raw(addr.as_slice())))
    }

    /// Check if a topic is present in the bloom filter
    fn is_topic_in_bloom(bloom: &Bloom, topic: &str) -> Result<bool> {
        let topic_str = topic.strip_prefix("0x").unwrap_or(topic);
        let topic_bytes = hex::decode(topic_str)?;
        if topic_bytes.len() != 32 {
            anyhow::bail!("Invalid topic length");
        }

        let mut topic_array = [0u8; 32];
        topic_array.copy_from_slice(&topic_bytes);
        let topic_hash = B256::from(topic_array);

        Ok(bloom.contains_input(BloomInput::Raw(topic_hash.as_slice())))
    }

    /// Convert TxsLog to alloy Log format
    fn convert_txs_log_to_alloy_log(txs_log: &TxsLog, tx_hash: &str) -> Result<Log> {
        // Parse address
        let address_str = txs_log.address.strip_prefix("0x").unwrap_or(&txs_log.address);
        let address_bytes = hex::decode(address_str)?;
        if address_bytes.len() != 20 {
            anyhow::bail!("Invalid address length");
        }
        let mut addr_bytes = [0u8; 20];
        addr_bytes.copy_from_slice(&address_bytes);
        let address = Address::from(addr_bytes);

        // Parse topics
        let mut topics = Vec::new();
        for topic_str in &txs_log.topics {
            let topic_clean = topic_str.strip_prefix("0x").unwrap_or(topic_str);
            let topic_bytes = hex::decode(topic_clean)?;
            if topic_bytes.len() != 32 {
                anyhow::bail!("Invalid topic length");
            }
            let mut topic_array = [0u8; 32];
            topic_array.copy_from_slice(&topic_bytes);
            topics.push(B256::from(topic_array));
        }

        // Parse data
        let data_str = txs_log.data.strip_prefix("0x").unwrap_or(&txs_log.data);
        let data = hex::decode(data_str)?.into();

        // Parse transaction hash
        let tx_hash_str = tx_hash.strip_prefix("0x").unwrap_or(tx_hash);
        let tx_hash_bytes = hex::decode(tx_hash_str)?;
        if tx_hash_bytes.len() != 32 {
            anyhow::bail!("Invalid transaction hash length");
        }
        let mut tx_hash_array = [0u8; 32];
        tx_hash_array.copy_from_slice(&tx_hash_bytes);
        let transaction_hash = B256::from(tx_hash_array);

        Ok(Log {
            inner: alloy_primitives::Log {
                address,
                data: alloy_primitives::LogData::new(topics, data).unwrap(),
            },
            block_hash: None,
            block_number: None,
            block_timestamp: None,
            transaction_hash: Some(transaction_hash),
            transaction_index: None,
            log_index: None,
            removed: false,
        })
    }

    pub fn filter_logs_with_bloom(
        payload: &TxsPayload,
        target_addresses: &[&str],
        target_topics: &[&str],
    ) -> Result<Vec<Log>> {
        let bloom = Self::parse_bloom(&payload.diff.logs_bloom)?;
        let mut filtered_logs = Vec::new();

        // Quick bloom filter check first
        let mut bloom_matches = false;

        // Check if any target addresses are in bloom
        for address in target_addresses {
            if Self::is_address_in_bloom(&bloom, address)? {
                for topic in target_topics {
                    if Self::is_topic_in_bloom(&bloom, topic)? {
                        bloom_matches = true;
                        debug!("Address {} and topic {} found in bloom filter", address, topic);
                        break;
                    }
                }
            }
        }

        if !bloom_matches {
            anyhow::bail!("no matched bloom filter found");
        }

        debug!("Bloom filter indicates potential matches, performing detailed log filtering...");

        // If bloom filter indicates potential matches, do detailed filtering
        for (tx_hash, receipt) in &payload.metadata.receipts {
            if let Some(eip1559_data) = &receipt.eip1559 {
                for log in &eip1559_data.logs {
                    let mut matches = false;

                    // Check if log address matches any target address
                    for target_addr in target_addresses {
                        if log.address.to_lowercase() == target_addr.to_lowercase() {
                            for log_topic in &log.topics {
                                for target_topic in target_topics {
                                    if log_topic.to_lowercase() == target_topic.to_lowercase() {
                                        matches = true;
                                        break;
                                    }
                                }
                                if matches {
                                    break;
                                }
                            }
                        }
                    }

                    if matches {
                        debug!(
                            "Matched log in transaction {}: address={}, topics={:?}",
                            tx_hash, log.address, log.topics
                        );

                        // Convert TxsLog to alloy Log
                        let alloy_log = Self::convert_txs_log_to_alloy_log(log, tx_hash)?;
                        filtered_logs.push(alloy_log);
                    }
                }
            }
        }

        Ok(filtered_logs)
    }

    async fn monitor_orders(
        market_addr: Address,
        provider: Arc<P>,
        new_order_tx: mpsc::Sender<Box<OrderRequest>>,
        cancel_token: CancellationToken,
    ) -> Result<(), FbMarketMonitorErr> {
        let ws_url = "wss://mainnet.flashblocks.base.org/ws";
        tracing::info!("🚀 Starting Flashblocks Test Client");

        let url = Url::parse(ws_url)
            .map_err(|e| FbMarketMonitorErr::UnexpectedErr(anyhow::anyhow!(e)))?;

        tracing::info!("Connecting to flashblocks WebSocket: {}", ws_url);

        let mut backoff = Duration::from_secs(1);
        const MAX_BACKOFF: Duration = Duration::from_secs(10);

        loop {
            match connect_async(url.as_str()).await {
                Ok((ws_stream, _)) => {
                    tracing::info!("✅ WebSocket connection established");
                    backoff = Duration::from_secs(1); // Reset backoff on successful connection

                    let (_, mut read) = ws_stream.split();

                    while let Some(msg) = read.next().await {
                        match msg {
                            Ok(Message::Binary(bytes)) => {
                                // tracing::info!("📨 Received binary message ({} bytes)", bytes.len());
                                let market_addr_str = market_addr.to_string();
                                let target_addresses = &[market_addr_str.as_str()];

                                let target_topics = [
                                    "0x514a642174f202700c54726383c13321326925ff87df30f0bfbf49d9adfc41a6",
                                ];
                                let text = Self::try_parse_message(&bytes).map_err(|e| {
                                    FbMarketMonitorErr::UnexpectedErr(anyhow::anyhow!("{}", e))
                                })?;
                                let payload: TxsPayload =
                                    serde_json::from_str(&text).map_err(|e| {
                                        FbMarketMonitorErr::UnexpectedErr(anyhow::anyhow!(e))
                                    })?;

                                // Filter logs using bloom filter
                                match Self::filter_logs_with_bloom(
                                    &payload,
                                    target_addresses,
                                    &target_topics,
                                ) {
                                    Ok(logs) => {
                                        if logs.len() <= 0 {
                                            continue;
                                        }
                                        debug!("Found {} matching logs after bloom filter optimization", logs.len());

                                        let decoded_logs = logs.iter().filter_map(|log| {
                                            match log.log_decode::<IBoundlessMarket::RequestSubmitted>() {
                                                Ok(res) => Some(res),
                                                Err(err) => {
                                                    tracing::error!("Failed to decode RequestSubmitted log: {err:?}");
                                                    None
                                                }
                                            }
                                        });
                                        for log in decoded_logs {
                                            let event = &log.inner.data;
                                            let request_id = U256::from(event.requestId);
                                            let chain_id = 8453;

                                            let new_order = OrderRequest::new(
                                                event.request.clone(),
                                                event.clientSignature.clone(),
                                                FulfillmentType::LockAndFulfill,
                                                market_addr,
                                                chain_id,
                                            );

                                            tracing::info!("new order found, {:?}", new_order);

                                            let order_id = new_order.id();
                                            if let Err(e) =
                                                new_order_tx.send(Box::new(new_order)).await
                                            {
                                                tracing::error!("Failed to send new on-chain order {} to OrderPicker: {}", order_id, e);
                                            } else {
                                                tracing::info!("Sent new on-chain order {} to OrderPicker via channel.", order_id);
                                            }
                                        }
                                    }
                                    Err(_e) => {
                                        // error!("❌ Failed to decode flashblock: {}", _e);
                                    }
                                }
                            }
                            Ok(Message::Text(text)) => {
                                tracing::info!("📨 Received text message: {}", text);
                            }
                            Ok(Message::Close(close_frame)) => {
                                tracing::info!("🔌 WebSocket connection closed: {:?}", close_frame);
                                break;
                            }
                            Ok(Message::Ping(data)) => {
                                tracing::info!("🏓 Received ping: {} bytes", data.len());
                            }
                            Ok(Message::Pong(data)) => {
                                tracing::info!("🏓 Received pong: {} bytes", data.len());
                            }
                            Ok(Message::Frame(_)) => {
                                tracing::info!("📦 Received frame message");
                            }
                            Err(_e) => {
                                error!("❌ Error receiving message: {}", _e);
                                break;
                            }
                        }
                    }
                }
                Err(_e) => {
                    error!("❌ WebSocket connection failed: {}", _e);
                    error!("🔄 Retrying in {:?}...", backoff);

                    tokio::time::sleep(backoff).await;
                    backoff = std::cmp::min(backoff * 2, MAX_BACKOFF);
                    continue;
                }
            }
        }

        tracing::info!("🏁 Flashblocks test completed");
        Ok(())
    }

    async fn monitor_orders_0(
        market_addr: Address,
        provider: Arc<P>,
        new_order_tx: mpsc::Sender<Box<OrderRequest>>,
        cancel_token: CancellationToken,
    ) -> Result<(), FbMarketMonitorErr> {
        let chain_id = provider.get_chain_id().await.context("Failed to get chain id")?;
        let market = BoundlessMarketService::new(market_addr, provider.clone(), Address::ZERO);

        let create_filter = || async {
            let event = market
                .instance()
                .RequestSubmitted_filter()
                .watch()
                .await
                .context("Failed to subscribe to RequestSubmitted event")?;
            Ok::<_, anyhow::Error>(event.into_stream())
        };

        let mut stream = create_filter().await?;
        tracing::info!("Subscribed to RequestSubmitted event");

        loop {
            tokio::select! {
                log_res = stream.next() => {
                    match log_res {
                        Some(Ok((event, _))) => {
                            if let Err(err) = Self::process_event(
                                event,
                                provider.clone(),
                                market_addr,
                                chain_id,
                                &new_order_tx,
                            )
                            .await
                            {
                                let event_err = FbMarketMonitorErr::LogProcessingFailed(err);
                                tracing::error!("Failed to process event log: {event_err:?}");
                            }
                        }
                        Some(Err(err)) => {
                            let event_err = FbMarketMonitorErr::EventPollingErr(anyhow::anyhow!(err));
                            tracing::warn!("Failed to fetch event log: {event_err:?}");
                        }
                        None => {
                            tracing::warn!("Event stream ended unexpectedly. Recreating subscription...");
                            stream = create_filter().await?;
                            tracing::info!("Recreated RequestSubmitted event subscription");
                        }
                    }
                }
                _ = cancel_token.cancelled() => {
                    return Ok(());
                }
            }
        }
    }

    async fn process_event(
        event: IBoundlessMarket::RequestSubmitted,
        provider: Arc<P>,
        market_addr: Address,
        chain_id: u64,
        new_order_tx: &mpsc::Sender<Box<OrderRequest>>,
    ) -> Result<()> {
        tracing::info!("Detected new on-chain request 0x{:x}", event.requestId);
        // Check the request id flag to determine if the request is smart contract signed. If so we verify the
        // ERC1271 signature by calling isValidSignature on the smart contract client. Otherwise we verify the
        // the signature as an ECDSA signature.
        let request_id = RequestId::from_lossy(event.requestId);
        if request_id.smart_contract_signed {
            let erc1271 = IERC1271::new(request_id.addr, provider);
            let request_hash = event.request.signing_hash(market_addr, chain_id)?;
            tracing::debug!(
                "Validating ERC1271 signature for request 0x{:x}, calling contract: {} with hash {:x}",
                event.requestId,
                request_id.addr,
                request_hash
            );
            match erc1271.isValidSignature(request_hash, event.clientSignature.clone()).call().await
            {
                Ok(magic_value) => {
                    if magic_value != ERC1271_MAGIC_VALUE {
                        tracing::warn!("Invalid ERC1271 signature for request 0x{:x}, contract: {} returned magic value: 0x{:x}", event.requestId, request_id.addr, magic_value);
                        return Ok(());
                    }
                }
                Err(err) => {
                    tracing::warn!("Failed to call ERC1271 isValidSignature for request 0x{:x}, contract: {} - {err:?}", event.requestId, request_id.addr);
                    return Ok(());
                }
            }
        } else if let Err(err) =
            event.request.verify_signature(&event.clientSignature, market_addr, chain_id)
        {
            tracing::warn!("Failed to validate order signature: 0x{:x} - {err:?}", event.requestId);
            return Ok(()); // Return early without propagating the error if signature verification fails.
        }

        let new_order = OrderRequest::new(
            event.request.clone(),
            event.clientSignature.clone(),
            FulfillmentType::LockAndFulfill,
            market_addr,
            chain_id,
        );

        let order_id = new_order.id();
        if let Err(e) = new_order_tx.send(Box::new(new_order)).await {
            tracing::error!("Failed to send new on-chain order {} to OrderPicker: {}", order_id, e);
        } else {
            tracing::trace!("Sent new on-chain order {} to OrderPicker via channel.", order_id);
        }
        Ok(())
    }

    async fn monitor(&self, cancel_token: CancellationToken) -> Result<(), FbMarketMonitorErr> {
        Ok(())
    }
}

impl<P> RetryTask for FbMarketMonitor<P>
where
    P: Provider<Ethereum> + 'static + Clone,
{
    type Error = FbMarketMonitorErr;
    fn spawn(&self, cancel_token: CancellationToken) -> RetryRes<Self::Error> {
        let lookback_blocks = self.lookback_blocks;
        let market_addr = self.market_addr;
        let provider = self.provider.clone();
        let prover_addr = self.prover_addr;
        let chain_monitor = self.chain_monitor.clone();
        let new_order_tx = self.new_order_tx.clone();
        let db = self.db.clone();
        let order_stream = self.order_stream.clone();
        let order_state_tx = self.order_state_tx.clone();

        Box::pin(async move {
            tracing::info!("Starting up flashblocks monitor");

            tokio::try_join!(Self::monitor_orders(
                market_addr,
                provider.clone(),
                new_order_tx.clone(),
                cancel_token.clone()
            ))
            .map_err(SupervisorErr::Recover)?;
            Ok(())
        })
    }
}
