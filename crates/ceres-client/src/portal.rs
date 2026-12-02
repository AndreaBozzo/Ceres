//! Portal client factory and enum dispatch.
//!
//! This module provides a unified interface for working with different
//! portal clients through the [`PortalClientEnum`] enum.
//!
//! # Why an Enum Instead of `dyn Trait`?
//!
//! The [`PortalClient`] trait uses `impl Future` return types (RPITIT)
//! and an associated type `PortalData`, making it not object-safe.
//! We use an enum for static dispatch, following the same pattern as
//! [`EmbeddingProviderEnum`](crate::provider::EmbeddingProviderEnum).

use ceres_core::config::{DcatProfile, PortalType};
use ceres_core::error::AppError;
use ceres_core::models::NewDataset;
use ceres_core::traits::{PortalClient, PortalClientFactory};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;

use crate::arcgis::{ArcGisClient, ArcGisDataset};
use crate::ckan::{CkanClient, CkanDataset};
use crate::datajson::{DataJsonClient, DataJsonDataset};
use crate::dcat::{DcatClient, DcatDataset};
use crate::ogc_records::{OgcRecord, OgcRecordsClient};
use crate::opendatasoft::{OpenDataSoftClient, OpenDataSoftDataset};
use crate::sdmx::{SdmxClient, SdmxDataflow};
use crate::socrata::{SocrataClient, SocrataDataset};
use crate::sparql::SparqlDcatClient;
use crate::stac::{StacClient, StacCollection};

/// Portal-specific dataset data, wrapping concrete types from each portal client.
#[derive(Debug, Clone)]
pub enum PortalDataEnum {
    /// Data from a CKAN portal.
    Ckan(CkanDataset),
    /// Data from a DCAT-AP portal.
    Dcat(DcatDataset),
    /// Data from a static Project Open Data / DCAT-US catalog.
    DataJson(DataJsonDataset),
    /// Data from a Socrata Discovery API catalog.
    Socrata(SocrataDataset),
    /// Data from an OpenDataSoft Explore API catalog.
    OpenDataSoft(OpenDataSoftDataset),
    /// Data from an ArcGIS Hub Search API catalog.
    ArcGis(ArcGisDataset),
    /// Data from an OGC CSW catalogue.
    OgcRecords(OgcRecord),
    /// Data from a STAC API Collection.
    Stac(StacCollection),
    /// Data from an SDMX REST service dataflow.
    Sdmx(SdmxDataflow),
}

/// Unified portal client that wraps concrete portal implementations.
///
/// This enum allows runtime selection of portal clients while
/// implementing the `PortalClient` trait.
#[derive(Clone)]
pub enum PortalClientEnum {
    /// CKAN portal client.
    Ckan(CkanClient),
    /// DCAT-AP udata REST portal client.
    Dcat(DcatClient),
    /// DCAT-AP SPARQL endpoint client.
    SparqlDcat(SparqlDcatClient),
    /// Static Project Open Data / DCAT-US `data.json` client.
    DataJson(DataJsonClient),
    /// Socrata Discovery API client.
    Socrata(SocrataClient),
    /// OpenDataSoft Explore API v2.1 client.
    OpenDataSoft(OpenDataSoftClient),
    /// ArcGIS Hub Search API client.
    ArcGis(ArcGisClient),
    /// OGC CSW 2.0.2 catalogue client.
    OgcRecords(OgcRecordsClient),
    /// Collection-level STAC API client.
    Stac(StacClient),
    /// Dataflow-level SDMX REST client.
    Sdmx(SdmxClient),
}

impl PortalClient for PortalClientEnum {
    type PortalData = PortalDataEnum;

    fn portal_type(&self) -> &'static str {
        match self {
            Self::Ckan(c) => c.portal_type(),
            Self::Dcat(c) => c.portal_type(),
            Self::SparqlDcat(c) => c.portal_type(),
            Self::DataJson(c) => c.portal_type(),
            Self::Socrata(c) => c.portal_type(),
            Self::OpenDataSoft(c) => c.portal_type(),
            Self::ArcGis(c) => c.portal_type(),
            Self::OgcRecords(c) => c.portal_type(),
            Self::Stac(c) => c.portal_type(),
            Self::Sdmx(c) => c.portal_type(),
        }
    }

    fn base_url(&self) -> &str {
        match self {
            Self::Ckan(c) => c.base_url(),
            Self::Dcat(c) => c.base_url(),
            Self::SparqlDcat(c) => c.base_url(),
            Self::DataJson(c) => c.base_url(),
            Self::Socrata(c) => c.base_url(),
            Self::OpenDataSoft(c) => c.base_url(),
            Self::ArcGis(c) => c.base_url(),
            Self::OgcRecords(c) => c.base_url(),
            Self::Stac(c) => c.base_url(),
            Self::Sdmx(c) => c.base_url(),
        }
    }

    async fn list_dataset_ids(&self) -> Result<Vec<String>, AppError> {
        match self {
            Self::Ckan(c) => c.list_dataset_ids().await,
            Self::Dcat(c) => c.list_dataset_ids().await,
            Self::SparqlDcat(c) => c.list_dataset_ids().await,
            Self::DataJson(c) => c.list_dataset_ids().await,
            Self::Socrata(c) => c.list_dataset_ids().await,
            Self::OpenDataSoft(c) => c.list_dataset_ids().await,
            Self::ArcGis(c) => c.list_dataset_ids().await,
            Self::OgcRecords(c) => c.list_dataset_ids().await,
            Self::Stac(c) => c.list_dataset_ids().await,
            Self::Sdmx(c) => c.list_dataset_ids().await,
        }
    }

    async fn get_dataset(&self, id: &str) -> Result<Self::PortalData, AppError> {
        match self {
            Self::Ckan(c) => c.get_dataset(id).await.map(PortalDataEnum::Ckan),
            Self::Dcat(c) => c.get_dataset(id).await.map(PortalDataEnum::Dcat),
            Self::SparqlDcat(c) => c.get_dataset(id).await.map(PortalDataEnum::Dcat),
            Self::DataJson(c) => c.get_dataset(id).await.map(PortalDataEnum::DataJson),
            Self::Socrata(c) => c.get_dataset(id).await.map(PortalDataEnum::Socrata),
            Self::OpenDataSoft(c) => c.get_dataset(id).await.map(PortalDataEnum::OpenDataSoft),
            Self::ArcGis(c) => c.get_dataset(id).await.map(PortalDataEnum::ArcGis),
            Self::OgcRecords(c) => c.get_dataset(id).await.map(PortalDataEnum::OgcRecords),
            Self::Stac(c) => c.get_dataset(id).await.map(PortalDataEnum::Stac),
            Self::Sdmx(c) => c.get_dataset(id).await.map(PortalDataEnum::Sdmx),
        }
    }

    fn into_new_dataset(
        data: Self::PortalData,
        portal_url: &str,
        url_template: Option<&str>,
        language: &str,
    ) -> NewDataset {
        match data {
            PortalDataEnum::Ckan(ckan_data) => {
                CkanClient::into_new_dataset(ckan_data, portal_url, url_template, language)
            }
            PortalDataEnum::Dcat(dcat_data) => {
                DcatClient::into_new_dataset(dcat_data, portal_url, url_template, language)
            }
            PortalDataEnum::DataJson(data) => {
                DataJsonClient::into_new_dataset(data, portal_url, url_template, language)
            }
            PortalDataEnum::Socrata(data) => {
                SocrataClient::into_new_dataset(data, portal_url, url_template, language)
            }
            PortalDataEnum::OpenDataSoft(data) => {
                OpenDataSoftClient::into_new_dataset(data, portal_url, url_template, language)
            }
            PortalDataEnum::ArcGis(data) => {
                ArcGisClient::into_new_dataset(data, portal_url, url_template, language)
            }
            PortalDataEnum::OgcRecords(data) => {
                OgcRecordsClient::into_new_dataset(data, portal_url, url_template, language)
            }
            PortalDataEnum::Stac(data) => {
                StacClient::into_new_dataset(data, portal_url, url_template, language)
            }
            PortalDataEnum::Sdmx(data) => {
                SdmxClient::into_new_dataset(data, portal_url, url_template, language)
            }
        }
    }

    async fn search_modified_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<Self::PortalData>, AppError> {
        match self {
            Self::Ckan(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Ckan).collect()),
            Self::Dcat(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Dcat).collect()),
            Self::SparqlDcat(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Dcat).collect()),
            Self::DataJson(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::DataJson).collect()),
            Self::Socrata(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Socrata).collect()),
            Self::OpenDataSoft(c) => c.search_modified_since(since).await.map(|datasets| {
                datasets
                    .into_iter()
                    .map(PortalDataEnum::OpenDataSoft)
                    .collect()
            }),
            Self::ArcGis(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::ArcGis).collect()),
            Self::OgcRecords(c) => c.search_modified_since(since).await.map(|datasets| {
                datasets
                    .into_iter()
                    .map(PortalDataEnum::OgcRecords)
                    .collect()
            }),
            Self::Stac(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Stac).collect()),
            Self::Sdmx(c) => c
                .search_modified_since(since)
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Sdmx).collect()),
        }
    }

    async fn search_all_datasets(&self) -> Result<Vec<Self::PortalData>, AppError> {
        match self {
            Self::Ckan(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Ckan).collect()),
            Self::Dcat(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Dcat).collect()),
            Self::SparqlDcat(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Dcat).collect()),
            Self::DataJson(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::DataJson).collect()),
            Self::Socrata(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Socrata).collect()),
            Self::OpenDataSoft(c) => c.search_all_datasets().await.map(|datasets| {
                datasets
                    .into_iter()
                    .map(PortalDataEnum::OpenDataSoft)
                    .collect()
            }),
            Self::ArcGis(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::ArcGis).collect()),
            Self::OgcRecords(c) => c.search_all_datasets().await.map(|datasets| {
                datasets
                    .into_iter()
                    .map(PortalDataEnum::OgcRecords)
                    .collect()
            }),
            Self::Stac(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Stac).collect()),
            Self::Sdmx(c) => c
                .search_all_datasets()
                .await
                .map(|datasets| datasets.into_iter().map(PortalDataEnum::Sdmx).collect()),
        }
    }

    fn search_all_datasets_stream(&self) -> BoxStream<'_, Result<Vec<Self::PortalData>, AppError>> {
        match self {
            Self::Ckan(c) => Box::pin(StreamExt::map(
                c.search_all_datasets_stream(),
                |r: Result<Vec<CkanDataset>, AppError>| {
                    r.map(|datasets| datasets.into_iter().map(PortalDataEnum::Ckan).collect())
                },
            )),
            Self::Dcat(c) => Box::pin(StreamExt::map(
                c.paginate_catalog_stream(None),
                |r: Result<Vec<DcatDataset>, AppError>| {
                    r.map(|datasets| datasets.into_iter().map(PortalDataEnum::Dcat).collect())
                },
            )),
            Self::SparqlDcat(c) => Box::pin(StreamExt::map(
                c.paginate_sparql_stream(),
                |r: Result<Vec<DcatDataset>, AppError>| {
                    r.map(|datasets| datasets.into_iter().map(PortalDataEnum::Dcat).collect())
                },
            )),
            Self::DataJson(c) => Box::pin(futures::stream::once(async move {
                c.search_all_datasets()
                    .await
                    .map(|datasets| datasets.into_iter().map(PortalDataEnum::DataJson).collect())
            })),
            Self::Socrata(c) => Box::pin(StreamExt::map(
                c.search_all_datasets_stream(),
                |r: Result<Vec<SocrataDataset>, AppError>| {
                    r.map(|datasets| datasets.into_iter().map(PortalDataEnum::Socrata).collect())
                },
            )),
            Self::OpenDataSoft(c) => Box::pin(StreamExt::map(
                c.search_all_datasets_stream(),
                |r: Result<Vec<OpenDataSoftDataset>, AppError>| {
                    r.map(|datasets| {
                        datasets
                            .into_iter()
                            .map(PortalDataEnum::OpenDataSoft)
                            .collect()
                    })
                },
            )),
            Self::ArcGis(c) => Box::pin(StreamExt::map(
                c.search_all_datasets_stream(),
                |r: Result<Vec<ArcGisDataset>, AppError>| {
                    r.map(|datasets| datasets.into_iter().map(PortalDataEnum::ArcGis).collect())
                },
            )),
            Self::OgcRecords(c) => Box::pin(StreamExt::map(c.paginate_stream(), |r| {
                r.map(|datasets| {
                    datasets
                        .into_iter()
                        .map(PortalDataEnum::OgcRecords)
                        .collect()
                })
            })),
            Self::Stac(c) => Box::pin(StreamExt::map(c.paginate_stream(), |r| {
                r.map(|datasets| datasets.into_iter().map(PortalDataEnum::Stac).collect())
            })),
            Self::Sdmx(c) => Box::pin(StreamExt::map(c.paginate_stream(), |r| {
                r.map(|datasets| datasets.into_iter().map(PortalDataEnum::Sdmx).collect())
            })),
        }
    }

    fn count_matches_catalog(&self) -> bool {
        match self {
            Self::Ckan(c) => c.count_matches_catalog(),
            Self::Dcat(_)
            | Self::SparqlDcat(_)
            | Self::DataJson(_)
            | Self::Socrata(_)
            | Self::OpenDataSoft(_)
            | Self::ArcGis(_)
            | Self::OgcRecords(_)
            | Self::Stac(_)
            | Self::Sdmx(_) => false,
        }
    }

    async fn dataset_count(&self) -> Result<usize, AppError> {
        match self {
            Self::Ckan(c) => c.dataset_count().await,
            Self::Dcat(_) => Err(AppError::Generic(
                "dataset_count not supported for DCAT udata REST portals".to_string(),
            )),
            Self::SparqlDcat(c) => c.dataset_count().await,
            Self::DataJson(_) => Err(AppError::Generic(
                "dataset_count is not available without downloading the static data.json catalog"
                    .to_string(),
            )),
            Self::Socrata(c) => c.dataset_count().await,
            Self::OpenDataSoft(c) => c.dataset_count().await,
            Self::ArcGis(c) => c.dataset_count().await,
            Self::OgcRecords(_) => Err(AppError::Generic(
                "dataset_count is not supported for OGC CSW catalogues".into(),
            )),
            Self::Stac(_) => Err(AppError::Generic(
                "dataset_count is not supported for STAC APIs".into(),
            )),
            Self::Sdmx(c) => c.dataset_count().await,
        }
    }
}

/// Factory that creates the appropriate portal client based on portal type.
///
/// This factory dispatches to the correct concrete client implementation
/// based on the [`PortalType`] parameter.
#[derive(Debug, Clone, Default)]
pub struct PortalClientFactoryEnum;

impl PortalClientFactoryEnum {
    /// Creates a new portal client factory.
    pub fn new() -> Self {
        Self
    }
}

/// Action API base for US data.gov, whose CKAN action endpoints relocated off
/// `catalog.data.gov` and now require an API key.
const DATA_GOV_ACTION_BASE: &str = "https://api.gsa.gov/technology/datagov/v3/action/";

/// Creates a CKAN client for `portal_url`, special-casing US data.gov.
///
/// `catalog.data.gov` no longer serves `/api/3/action/*` (it 404s); the action
/// API moved to `api.gsa.gov` and requires an API key, read from the
/// `DATA_GOV_API_KEY` environment variable. Datasets stay attributed to
/// `catalog.data.gov`. All other portals use the standard CKAN client.
fn ckan_client_for(portal_url: &str) -> Result<CkanClient, AppError> {
    let is_data_gov = reqwest::Url::parse(portal_url)
        .ok()
        .and_then(|u| {
            u.host_str()
                .map(|h| h.eq_ignore_ascii_case("catalog.data.gov"))
        })
        .unwrap_or(false);

    if is_data_gov {
        let api_key = std::env::var("DATA_GOV_API_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty());
        if api_key.is_none() {
            tracing::warn!(
                "Harvesting catalog.data.gov without DATA_GOV_API_KEY set; \
                 api.gsa.gov requires a key and requests will likely fail."
            );
        }
        CkanClient::new_with_api_base(portal_url, DATA_GOV_ACTION_BASE, api_key)
    } else {
        CkanClient::new(portal_url)
    }
}

impl PortalClientFactory for PortalClientFactoryEnum {
    type Client = PortalClientEnum;

    fn create(
        &self,
        portal_url: &str,
        portal_type: PortalType,
        language: &str,
        profile: Option<DcatProfile>,
        sparql_endpoint: Option<&str>,
        ogc_endpoint: Option<&str>,
    ) -> Result<Self::Client, AppError> {
        if profile.is_some() && portal_type != PortalType::Dcat {
            return Err(AppError::ConfigError(format!(
                "A DCAT profile was specified for portal '{portal_url}', but its type is '{portal_type}'. Profiles are only valid for 'dcat' portals."
            )));
        }
        if sparql_endpoint.is_some() && profile != Some(DcatProfile::Sparql) {
            return Err(AppError::ConfigError(format!(
                "A SPARQL endpoint was specified for portal '{portal_url}', but its profile is not 'sparql'."
            )));
        }
        if ogc_endpoint.is_some() && portal_type != PortalType::OgcRecords {
            return Err(AppError::ConfigError(format!(
                "An OGC endpoint was specified for portal '{portal_url}', but its type is '{portal_type}'. OGC endpoints are only valid for 'ogc_records' portals."
            )));
        }

        match portal_type {
            PortalType::Ckan => Ok(PortalClientEnum::Ckan(ckan_client_for(portal_url)?)),
            PortalType::Socrata => Ok(PortalClientEnum::Socrata(SocrataClient::new(portal_url)?)),
            PortalType::OpenDataSoft => Ok(PortalClientEnum::OpenDataSoft(
                OpenDataSoftClient::new(portal_url)?,
            )),
            PortalType::ArcGis => Ok(PortalClientEnum::ArcGis(ArcGisClient::new(portal_url)?)),
            PortalType::OgcRecords => Ok(PortalClientEnum::OgcRecords(OgcRecordsClient::new(
                portal_url,
                language,
                ogc_endpoint,
            )?)),
            PortalType::Stac => Ok(PortalClientEnum::Stac(StacClient::new(portal_url)?)),
            PortalType::Sdmx => Ok(PortalClientEnum::Sdmx(SdmxClient::new(
                portal_url, language,
            )?)),
            PortalType::Dcat => match profile.unwrap_or_default() {
                DcatProfile::UdataRest => Ok(PortalClientEnum::Dcat(DcatClient::new(
                    portal_url, language,
                )?)),
                DcatProfile::Sparql => Ok(PortalClientEnum::SparqlDcat(SparqlDcatClient::new(
                    portal_url,
                    language,
                    sparql_endpoint,
                )?)),
                DcatProfile::StaticJson => Ok(PortalClientEnum::DataJson(DataJsonClient::new(
                    portal_url, language,
                )?)),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_factory_creates_ckan_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory.create(
            "https://dati.comune.milano.it",
            PortalType::Ckan,
            "en",
            None,
            None,
            None,
        );
        assert!(client.is_ok());
        let client = client.unwrap();
        assert_eq!(client.portal_type(), "ckan");
        assert_eq!(client.base_url(), "https://dati.comune.milano.it/");
    }

    #[test]
    fn test_factory_creates_dcat_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory.create(
            "https://data.public.lu",
            PortalType::Dcat,
            "fr",
            None,
            None,
            None,
        );
        assert!(client.is_ok());
        let client = client.unwrap();
        assert_eq!(client.portal_type(), "dcat");
        assert_eq!(client.base_url(), "https://data.public.lu/");
    }

    #[test]
    fn test_factory_creates_sparql_dcat_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory.create(
            "https://data.europa.eu",
            PortalType::Dcat,
            "en",
            Some(DcatProfile::Sparql),
            None,
            None,
        );
        assert!(client.is_ok());
        let client = client.unwrap();
        assert_eq!(client.portal_type(), "dcat");
        assert_eq!(client.base_url(), "https://data.europa.eu/");
        assert!(matches!(client, PortalClientEnum::SparqlDcat(_)));
    }

    #[test]
    fn test_factory_creates_sparql_dcat_client_with_custom_endpoint() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory.create(
            "https://data.norge.no",
            PortalType::Dcat,
            "nb",
            Some(DcatProfile::Sparql),
            Some("https://sparql.fellesdatakatalog.digdir.no"),
            None,
        );
        assert!(client.is_ok());
        let client = client.unwrap();
        assert_eq!(client.portal_type(), "dcat");
        assert_eq!(client.base_url(), "https://data.norge.no/");
        assert!(matches!(client, PortalClientEnum::SparqlDcat(_)));
    }

    #[test]
    fn test_factory_dcat_default_profile_is_udata_rest() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://data.public.lu",
                PortalType::Dcat,
                "fr",
                None,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::Dcat(_)));
    }

    #[test]
    fn test_factory_creates_udata_client_for_explicit_profile() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://data.public.lu",
                PortalType::Dcat,
                "fr",
                Some(DcatProfile::UdataRest),
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::Dcat(_)));
    }

    #[test]
    fn test_factory_creates_static_json_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://www.data.va.gov/data.json",
                PortalType::Dcat,
                "en",
                Some(DcatProfile::StaticJson),
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::DataJson(_)));
    }

    #[test]
    fn test_factory_rejects_profile_on_non_dcat_portal() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://dati.comune.milano.it",
            PortalType::Ckan,
            "en",
            Some(DcatProfile::Sparql),
            None,
            None,
        );
        let err = result.err().expect("expected profile-on-ckan error");
        assert!(err.to_string().contains("only valid for 'dcat'"));
    }

    #[test]
    fn test_factory_rejects_sparql_endpoint_without_sparql_profile() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://data.public.lu",
            PortalType::Dcat,
            "fr",
            Some(DcatProfile::UdataRest),
            Some("https://example.org/sparql"),
            None,
        );
        let err = result
            .err()
            .expect("expected endpoint-without-sparql error");
        assert!(err.to_string().contains("not 'sparql'"));
    }

    #[test]
    fn test_factory_creates_opendatasoft_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://opendata.paris.fr",
                PortalType::OpenDataSoft,
                "fr",
                None,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::OpenDataSoft(_)));
        assert_eq!(client.portal_type(), "opendatasoft");
        assert_eq!(client.base_url(), "https://opendata.paris.fr/");
    }

    #[test]
    fn test_factory_rejects_profile_on_opendatasoft_portal() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://opendata.paris.fr",
            PortalType::OpenDataSoft,
            "fr",
            Some(DcatProfile::Sparql),
            None,
            None,
        );
        let err = result.err().expect("expected profile-on-ods error");
        assert!(err.to_string().contains("only valid for 'dcat'"));
    }

    #[test]
    fn test_factory_creates_arcgis_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://opendata.dc.gov",
                PortalType::ArcGis,
                "en",
                None,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::ArcGis(_)));
        assert_eq!(client.portal_type(), "arcgis");
        assert_eq!(client.base_url(), "https://opendata.dc.gov/");
    }

    #[test]
    fn test_factory_rejects_profile_on_arcgis_portal() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://opendata.dc.gov",
            PortalType::ArcGis,
            "en",
            Some(DcatProfile::Sparql),
            None,
            None,
        );
        let err = result.err().expect("expected profile-on-arcgis error");
        assert!(err.to_string().contains("only valid for 'dcat'"));
    }

    #[test]
    fn test_factory_creates_socrata_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://data.cityofnewyork.us",
                PortalType::Socrata,
                "en",
                None,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::Socrata(_)));
        assert_eq!(client.portal_type(), "socrata");
    }

    #[test]
    fn test_factory_creates_ogc_records_client_with_custom_endpoint() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://emodnet.ec.europa.eu",
                PortalType::OgcRecords,
                "en",
                None,
                None,
                Some("https://emodnet.ec.europa.eu/geonetwork/emodnet/eng/csw"),
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::OgcRecords(_)));
        assert_eq!(client.portal_type(), "ogc_records");
        assert_eq!(client.base_url(), "https://emodnet.ec.europa.eu/");
    }

    #[test]
    fn test_factory_creates_stac_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://stac.dataspace.copernicus.eu/v1/",
                PortalType::Stac,
                "en",
                None,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::Stac(_)));
        assert_eq!(client.portal_type(), "stac");
    }

    #[test]
    fn test_factory_creates_sdmx_client() {
        let factory = PortalClientFactoryEnum::new();
        let client = factory
            .create(
                "https://sdmx.oecd.org/public/rest",
                PortalType::Sdmx,
                "en",
                None,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(client, PortalClientEnum::Sdmx(_)));
        assert_eq!(client.portal_type(), "sdmx");
    }

    #[test]
    fn test_factory_rejects_profile_on_sdmx_portal() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://sdmx.oecd.org/public/rest",
            PortalType::Sdmx,
            "en",
            Some(DcatProfile::Sparql),
            None,
            None,
        );
        let err = result.err().expect("expected profile-on-sdmx error");
        assert!(err.to_string().contains("only valid for 'dcat'"));
    }

    #[test]
    fn test_factory_rejects_ogc_endpoint_on_non_ogc_portal() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://dati.comune.milano.it",
            PortalType::Ckan,
            "en",
            None,
            None,
            Some("https://example.org/csw"),
        );
        let err = result.err().expect("expected ogc-endpoint-on-ckan error");
        assert!(err.to_string().contains("only valid for 'ogc_records'"));
    }

    #[test]
    fn test_factory_rejects_sparql_endpoint_on_ogc_portal() {
        let factory = PortalClientFactoryEnum::new();
        let result = factory.create(
            "https://emodnet.ec.europa.eu",
            PortalType::OgcRecords,
            "en",
            None,
            Some("https://example.org/sparql"),
            None,
        );
        let err = result.err().expect("expected sparql-endpoint-on-ogc error");
        assert!(err.to_string().contains("not 'sparql'"));
    }
}
