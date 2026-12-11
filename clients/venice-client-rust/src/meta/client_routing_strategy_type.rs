//! Client routing strategy type enumeration.
//!
//! Defines different routing strategy types for client-side routing in Venice Fast Client.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient.meta.ClientRoutingStrategyType`
//! Location: `/venice/clients/venice-client/src/main/java/com/linkedin/venice/fastclient/meta/ClientRoutingStrategyType.java`
//!
//! # Strategy Types
//!
//! - [`LeastLoaded`](ClientRoutingStrategyType::LeastLoaded): Select replicas based on the least number of pending requests from the local client's perspective
//! - [`HelixAssisted`](ClientRoutingStrategyType::HelixAssisted): Select replicas prioritizing hosts from the same helix/zone group to minimize request blast radius for batch gets
//!
//! # Example
//!
//! ```
//! use venice_client::meta::ClientRoutingStrategyType;
//!
//! let strategy = ClientRoutingStrategyType::HelixAssisted;
//! assert_eq!(strategy.to_string(), "HELIX_ASSISTED");
//!
//! let default_strategy = ClientRoutingStrategyType::default();
//! assert_eq!(default_strategy, ClientRoutingStrategyType::HelixAssisted);
//! ```

/// Different routing strategy types for client-side routing.
///
/// Maps to `com.linkedin.venice.fastclient.meta.ClientRoutingStrategyType` in Java.
///
/// # Variants
///
/// - `LeastLoaded`: Select replicas based on the least number of pending requests from the local client's perspective.
///   This strategy tracks pending requests per replica and routes to the replica with the fewest outstanding requests.
///
/// - `HelixAssisted`: Select replicas prioritizing using hosts from the same helix/zone group to minimize request blast
///   radius for batch gets. This strategy uses Helix group information to distribute load evenly across groups and
///   reduce cross-zone traffic.
///
/// # Default
///
/// The default strategy is `HelixAssisted`, matching the Java implementation behavior.
///
/// # Example
///
/// ```
/// use venice_client::meta::ClientRoutingStrategyType;
///
/// let strategy = ClientRoutingStrategyType::HelixAssisted;
/// match strategy {
///     ClientRoutingStrategyType::LeastLoaded => println!("Using least loaded strategy"),
///     ClientRoutingStrategyType::HelixAssisted => println!("Using Helix-assisted strategy"),
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientRoutingStrategyType {
    /// Select replicas based on least number of pending requests.
    ///
    /// **Java**: `ClientRoutingStrategyType.LEAST_LOADED`
    ///
    /// This strategy tracks the number of pending requests per replica from the local client's
    /// perspective and routes new requests to the replica with the fewest outstanding requests.
    /// This provides dynamic load balancing based on actual request latency.
    LeastLoaded,

    /// Select replicas using Helix group awareness.
    ///
    /// **Java**: `ClientRoutingStrategyType.HELIX_ASSISTED`
    ///
    /// This strategy prioritizes hosts from the same helix/zone group to minimize request blast
    /// radius for batch gets. It distributes requests evenly across Helix groups using round-robin
    /// and falls back to other groups if the preferred group is unavailable.
    HelixAssisted,
}

impl ClientRoutingStrategyType {
    /// Convert to string representation matching Java enum name.
    ///
    /// # Returns
    ///
    /// - `"LEAST_LOADED"` for `LeastLoaded`
    /// - `"HELIX_ASSISTED"` for `HelixAssisted`
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::ClientRoutingStrategyType;
    ///
    /// assert_eq!(ClientRoutingStrategyType::LeastLoaded.to_string(), "LEAST_LOADED");
    /// assert_eq!(ClientRoutingStrategyType::HelixAssisted.to_string(), "HELIX_ASSISTED");
    /// ```
    pub fn as_str(&self) -> &'static str {
        match self {
            ClientRoutingStrategyType::LeastLoaded => "LEAST_LOADED",
            ClientRoutingStrategyType::HelixAssisted => "HELIX_ASSISTED",
        }
    }
}

impl Default for ClientRoutingStrategyType {
    /// Default strategy is `HelixAssisted`.
    ///
    /// Java's `ClientConfig` defaults to `LEAST_LOADED` instead; this client defaults to
    /// helix-assisted routing, which returns the first allowed replica rather than filtering all of
    /// them.
    fn default() -> Self {
        ClientRoutingStrategyType::HelixAssisted
    }
}

impl std::str::FromStr for ClientRoutingStrategyType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "LeastLoaded" | "LEAST_LOADED" => Ok(Self::LeastLoaded),
            "HelixAssisted" | "HELIX_ASSISTED" => Ok(Self::HelixAssisted),
            _ => Err(format!("Unknown ClientRoutingStrategyType: '{s}'")),
        }
    }
}

impl std::fmt::Display for ClientRoutingStrategyType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strategy_type_values() {
        let least_loaded = ClientRoutingStrategyType::LeastLoaded;
        let helix_assisted = ClientRoutingStrategyType::HelixAssisted;

        assert_eq!(least_loaded.as_str(), "LEAST_LOADED");
        assert_eq!(helix_assisted.as_str(), "HELIX_ASSISTED");
    }

    #[test]
    fn test_strategy_type_display() {
        assert_eq!(
            ClientRoutingStrategyType::LeastLoaded.to_string(),
            "LEAST_LOADED"
        );
        assert_eq!(
            ClientRoutingStrategyType::HelixAssisted.to_string(),
            "HELIX_ASSISTED"
        );
    }

    #[test]
    fn test_strategy_type_default() {
        let default_strategy = ClientRoutingStrategyType::default();
        assert_eq!(default_strategy, ClientRoutingStrategyType::HelixAssisted);
    }

    #[test]
    fn test_strategy_type_equality() {
        let strategy1 = ClientRoutingStrategyType::LeastLoaded;
        let strategy2 = ClientRoutingStrategyType::LeastLoaded;
        let strategy3 = ClientRoutingStrategyType::HelixAssisted;

        assert_eq!(strategy1, strategy2);
        assert_ne!(strategy1, strategy3);
    }

    #[test]
    fn test_strategy_type_clone() {
        let original = ClientRoutingStrategyType::HelixAssisted;
        let cloned = original;

        assert_eq!(original, cloned);
    }

    #[test]
    fn test_strategy_type_debug() {
        let strategy = ClientRoutingStrategyType::LeastLoaded;
        let debug_str = format!("{:?}", strategy);

        assert!(debug_str.contains("LeastLoaded"));
    }

    #[test]
    fn test_from_str_camel_case() {
        assert_eq!(
            "LeastLoaded".parse::<ClientRoutingStrategyType>().unwrap(),
            ClientRoutingStrategyType::LeastLoaded
        );
        assert_eq!(
            "HelixAssisted"
                .parse::<ClientRoutingStrategyType>()
                .unwrap(),
            ClientRoutingStrategyType::HelixAssisted
        );
    }

    #[test]
    fn test_from_str_screaming_snake_case() {
        assert_eq!(
            "LEAST_LOADED".parse::<ClientRoutingStrategyType>().unwrap(),
            ClientRoutingStrategyType::LeastLoaded
        );
        assert_eq!(
            "HELIX_ASSISTED"
                .parse::<ClientRoutingStrategyType>()
                .unwrap(),
            ClientRoutingStrategyType::HelixAssisted
        );
    }

    #[test]
    fn test_from_str_unknown_returns_error() {
        assert!("bogus".parse::<ClientRoutingStrategyType>().is_err());
        assert!("leastloaded".parse::<ClientRoutingStrategyType>().is_err());
    }
}
