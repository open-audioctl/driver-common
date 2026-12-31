//! Shared translation catalog loader and mandatory key lookup helpers for drivers.

use open_audioctl_contract::{ContractError, ContractErrorCode, LocaleCatalog, ResolvedCatalog};

/// Build a [`LocaleCatalog`] from embedded English (`en`) and Russian (`ru`) JSON strings.
///
/// # Errors
///
/// Returns [`serde_json::Error`] if either JSON catalog is malformed.
pub fn load_catalog(en: &str, ru: &str) -> Result<LocaleCatalog, serde_json::Error> {
    let mut catalog = LocaleCatalog::new();
    catalog.insert_json("en", en)?;
    catalog.insert_json("ru", ru)?;
    Ok(catalog)
}

/// Look up a mandatory localized string from a pre-resolved [`ResolvedCatalog`].
///
/// Never echoes raw translation keys back to the caller.
///
/// # Errors
///
/// Returns [`ContractErrorCode::InternalError`] if a required translation key is missing.
pub fn tr<'a>(view: &ResolvedCatalog<'a>, key: &str) -> Result<&'a str, ContractError> {
    view.require(key)
        .map_err(|msg| ContractError::new(ContractErrorCode::InternalError, msg))
}

#[cfg(test)]
mod tests {
    use open_audioctl_contract::Locale;

    use super::*;

    #[test]
    fn loads_catalog_and_maps_missing_key_to_internal_error() {
        let catalog = load_catalog(r#"{"a":"Hello"}"#, r#"{"a":"Привет"}"#).expect("catalog");
        let ru = catalog.for_locale(&Locale::parse("ru_RU.UTF-8"));
        assert_eq!(tr(&ru, "a").expect("ru"), "Привет");
        let en = catalog.for_locale(&Locale::parse("zz_ZZ"));
        assert_eq!(tr(&en, "a").expect("en"), "Hello");
        let err = tr(&en, "missing").expect_err("missing key");
        assert_eq!(err.code, ContractErrorCode::InternalError);
    }
}
