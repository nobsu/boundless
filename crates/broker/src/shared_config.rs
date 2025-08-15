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

//! Shared configuration module for dynamic runtime configuration
//! 
//! This module provides a global configuration manager that can be updated
//! at runtime via HTTP API without restarting the process.
//! 
//! # Usage Example
//! 
//! ```rust,no_run
//! ```
//! 
//! # HTTP API Usage
//! 
//! ```bash
//! # Get current configuration
//! curl http://localhost:9999/config
//! 
//! # Update priority gas to 2 gwei
//! curl -X POST http://localhost:9999/config/priority-gas \
//!   -H "Content-Type: application/json" \
//!   -d '{"priority_gas": 2000000000}'
//! 
//! # Disable priority gas
//! curl -X POST http://localhost:9999/config/priority-gas/disable
//! ```
//! 
//! # API Endpoints
//! 
//! - `GET /config` - Get current configuration
//! - `POST /config/priority-gas` - Update priority gas value
//! - `POST /config/priority-gas/disable` - Disable priority gas

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;
use axum::{
    extract::State,
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use anyhow::Result;

/// Global shared configuration manager instance
static GLOBAL_SHARED_CONFIG: OnceCell<Arc<SharedConfig>> = OnceCell::const_new();

/// Shared configuration manager for dynamic runtime configuration
#[derive(Debug)]
pub struct SharedConfig {
    /// Priority gas value (0 means disabled)
    priority_gas: AtomicU64,
    // TODO: Add other dynamic parameters here in the future
    // max_gas_price: AtomicU64,
    // retry_count: AtomicU64,
    // timeout_seconds: AtomicU64,
}

impl SharedConfig {
    /// Create a new shared configuration with default values
    pub fn new(initial_priority_gas: u64) -> Self {
        Self {
            priority_gas: AtomicU64::new(initial_priority_gas),
        }
    }

    /// Get current priority gas value
    pub fn get_priority_gas(&self) -> Option<u64> {
        let gas = self.priority_gas.load(Ordering::Relaxed);
        if gas == 0 {
            None
        } else {
            Some(gas)
        }
    }

    /// Set priority gas value
    pub fn set_priority_gas(&self, gas: u64) {
        self.priority_gas.store(gas, Ordering::Relaxed);
        tracing::info!("Priority gas updated to: {}", gas);
    }

    /// Disable priority gas (set to 0)
    pub fn disable_priority_gas(&self) {
        self.priority_gas.store(0, Ordering::Relaxed);
        tracing::info!("Priority gas disabled");
    }
}

/// Initialize the global shared configuration
pub async fn init_shared_config(initial_priority_gas: u64) -> Arc<SharedConfig> {
    let config = Arc::new(SharedConfig::new(initial_priority_gas));
    GLOBAL_SHARED_CONFIG.set(config.clone())
        .map_err(|_| "Shared config already initialized")
        .expect("Failed to initialize shared config");
    config
}

/// Get the global shared configuration
pub fn get_shared_config() -> Option<Arc<SharedConfig>> {
    GLOBAL_SHARED_CONFIG.get().cloned()
}

/// Get current priority gas value from global config
pub fn get_global_priority_gas() -> Option<u64> {
    get_shared_config()?.get_priority_gas()
}

/// Set global priority gas value
pub fn set_global_priority_gas(gas: u64) {
    if let Some(config) = get_shared_config() {
        config.set_priority_gas(gas);
    }
}

/// HTTP API structures
#[derive(Deserialize)]
pub struct UpdatePriorityGasRequest {
    pub priority_gas: u64,
}

#[derive(Serialize)]
pub struct ConfigResponse {
    pub priority_gas: Option<u64>,
    pub status: String,
}

#[derive(Serialize)]
pub struct ErrorResponse {
    pub error: String,
}

/// HTTP handlers
async fn get_config() -> Json<ConfigResponse> {
    let current_gas = get_global_priority_gas();
    Json(ConfigResponse {
        priority_gas: current_gas,
        status: if current_gas.is_some() {
            "enabled".to_string()
        } else {
            "disabled".to_string()
        },
    })
}

async fn update_priority_gas(
    Json(payload): Json<UpdatePriorityGasRequest>,
) -> Result<Json<ConfigResponse>, (StatusCode, Json<ErrorResponse>)> {
    let config = get_shared_config().ok_or_else(|| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: "Shared config not initialized".to_string(),
            }),
        )
    })?;

    config.set_priority_gas(payload.priority_gas);

    Ok(Json(ConfigResponse {
        priority_gas: Some(payload.priority_gas),
        status: "updated".to_string(),
    }))
}

async fn disable_priority_gas() -> Result<Json<ConfigResponse>, (StatusCode, Json<ErrorResponse>)> {
    let config = get_shared_config().ok_or_else(|| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: "Shared config not initialized".to_string(),
            }),
        )
    })?;

    config.disable_priority_gas();

    Ok(Json(ConfigResponse {
        priority_gas: None,
        status: "disabled".to_string(),
    }))
}

/// Create HTTP router for configuration management
pub fn create_config_router() -> Router {
    Router::new()
        .route("/config", get(get_config))
        .route("/config/priority-gas", post(update_priority_gas))
        .route("/config/priority-gas/disable", post(disable_priority_gas))
}

/// Start HTTP server for configuration management
/// Port is read from SHARED_CONFIG_PORT environment variable, defaults to 3001
pub async fn start_config_server() -> Result<()> {
    let port: u16 = std::env::var("SHARED_CONFIG_PORT")
        .unwrap_or_else(|_| "9999".to_string())
        .parse()
        .unwrap_or(9999);
        
    let app = create_config_router();
    
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
    tracing::info!("Configuration management server listening on http://127.0.0.1:{}", port);
    tracing::info!("API endpoints:");
    tracing::info!("  GET    /config                      - Get current configuration");
    tracing::info!("  POST   /config/priority-gas         - Update priority gas");
    tracing::info!("  POST   /config/priority-gas/disable - Disable priority gas");
    
    axum::serve(listener, app).await?;
    Ok(())
}

/// Start HTTP server with cancellation token support
pub async fn start_http_server(cancel_token: CancellationToken) -> Result<()> {
    let port: u16 = std::env::var("SHARED_CONFIG_PORT")
        .unwrap_or_else(|_| "9999".to_string())
        .parse()
        .unwrap_or(9999);
        
    let app = create_config_router();
    
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
    tracing::info!("Configuration management server listening on http://127.0.0.1:{}", port);
    tracing::info!("API endpoints:");
    tracing::info!("  GET    /config                      - Get current configuration");
    tracing::info!("  POST   /config/priority-gas         - Update priority gas");
    tracing::info!("  POST   /config/priority-gas/disable - Disable priority gas");
    
    tokio::select! {
        result = axum::serve(listener, app) => {
            result?;
        }
        _ = cancel_token.cancelled() => {
            tracing::info!("Shared config HTTP server shutting down gracefully");
        }
    }
    
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_shared_config() {
        let config = SharedConfig::new(1000);
        
        // Test initial value
        assert_eq!(config.get_priority_gas(), Some(1000));
        
        // Test update
        config.set_priority_gas(2000);
        assert_eq!(config.get_priority_gas(), Some(2000));
        
        // Test disable
        config.disable_priority_gas();
        assert_eq!(config.get_priority_gas(), None);
    }

    #[tokio::test]
    async fn test_global_config() {
        // Initialize global config
        let _config = init_shared_config(1500).await;
        
        // Test global access
        assert_eq!(get_global_priority_gas(), Some(1500));
        
        // Test global update
        set_global_priority_gas(2500);
        assert_eq!(get_global_priority_gas(), Some(2500));
    }
}