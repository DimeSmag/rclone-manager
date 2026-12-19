//! User Preset Templates persistence commands using rcman sub-settings

use std::collections::HashMap;

use crate::context::AppHandle;
use crate::services::settings::with_sub_settings;
use crate::utils::constants::SUB_TEMPLATES;
use log::info;

/// List all saved user preset templates as a dictionary map (id -> payload)
pub async fn list_user_templates(
    app: AppHandle,
) -> Result<HashMap<String, serde_json::Value>, String> {
    let mut templates = with_sub_settings(
        &app,
        SUB_TEMPLATES,
        "backendErrors.settings.loadFailed",
        |templates| templates.get_all_values(),
    )
    .await?;
    templates.values_mut().for_each(normalize_template);
    Ok(templates)
}

fn normalize_template(template: &mut serde_json::Value) {
    if let Some(bisync) = template
        .get_mut("values")
        .and_then(|values| values.get_mut("bisync"))
    {
        crate::utils::json_helpers::normalize_bisync_config(bisync);
    }
}

/// Create or replace a template; `set` is an upsert, so saving and updating are one operation.
async fn store_template(
    app: &AppHandle,
    id: &str,
    mut template: serde_json::Value,
) -> Result<(), String> {
    normalize_template(&mut template);
    let id = id.to_owned();
    with_sub_settings(
        app,
        SUB_TEMPLATES,
        "backendErrors.settings.saveFailed",
        move |templates| templates.set(&id, &template),
    )
    .await
}

/// Save a new user preset template by id and payload
pub async fn save_user_template(
    app: AppHandle,
    id: String,
    template: serde_json::Value,
) -> Result<(), String> {
    store_template(&app, &id, template).await?;
    info!("User template {id} saved via rcman.");
    Ok(())
}

/// Update an existing user preset template by id and payload
pub async fn update_user_template(
    app: AppHandle,
    id: String,
    template: serde_json::Value,
) -> Result<(), String> {
    store_template(&app, &id, template).await?;
    info!("User template {id} updated via rcman.");
    Ok(())
}

/// Delete a user preset template by id
pub async fn delete_user_template(app: AppHandle, id: String) -> Result<(), String> {
    let deleted = id.clone();
    with_sub_settings(
        &app,
        SUB_TEMPLATES,
        "backendErrors.settings.deleteEntryFailed",
        move |templates| templates.delete(&deleted),
    )
    .await?;
    info!("User template {id} deleted via rcman.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::settings::{AppSettingsManager, schema::AppSettings};
    use serde_json::json;

    #[tokio::test]
    async fn templates_clean_bisync_on_read_and_write() {
        let directory = tempfile::tempdir().unwrap();
        let manager: AppSettingsManager = rcman::SettingsManager::builder("template-test", "1.0.0")
            .with_config_dir(directory.path())
            .with_schema::<AppSettings>()
            .with_sub_settings(rcman::SubSettingsConfig::singlefile(SUB_TEMPLATES))
            .build()
            .unwrap();
        let original = json!({"name": "Daily", "values": {
            "bisync": {"--RESYNC": null, "_config": {"resync_mode": " PATH2 ", "Transfers": 3}},
            "backend": {"resync": false}
        }});
        let store = manager.sub_settings(SUB_TEMPLATES).unwrap();
        store.set("id", &original).unwrap();
        let app = AppHandle::default();
        app.manage(manager);

        let expected = json!({"name": "Daily", "values": {
            "bisync": {"resyncMode": "path2", "_config": {"Transfers": 3}},
            "backend": {"resync": false}
        }});
        assert_eq!(
            list_user_templates(app.clone()).await.unwrap()["id"],
            expected
        );
        assert_eq!(store.get_value("id").unwrap(), original);
        store_template(&app, "id", original).await.unwrap();
        assert_eq!(store.get_value("id").unwrap(), expected);
    }
}
