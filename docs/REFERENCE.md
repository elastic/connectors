# Connector Reference (Home)
ℹ️ Find documentation for the following connector clients in the Elasticsearch docs.


This table provides an overview of our available connectors, their current support status, and the features they support.

The columns provide specific information about each connector:

* **Status**: Indicates whether the connector is in General Availability (GA), Technical Preview, Beta, or is an Example connector.
* **Elastic managed**: Specifies the versions of Elastic Cloud in which the connector is natively supported, if applicable. **All connectors are available as self-managed connector clients**.
* **Advanced sync rules**: Specifies the versions in which advanced sync rules are supported, if applicable.
* **Local binary extraction service**: Specifies the versions in which the local binary extraction service is supported, if applicable.
* **Incremental syncs**: Specifies the version in which incremental syncs began to be supported, if applicable.
* **Document level security**: Specifies the version in which document level security is supported, if applicable.
* **Code**: Provides a link to the connector's source code in this repository.

| Connector | Status | Native (Elastic Cloud) | [Advanced sync rules](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-sync-rules.html#es-sync-rules-advanced) | [Local binary extraction service](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-content-extraction.html#connectors-content-extraction-local) | [Incremental syncs](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-sync-types.html#connectors-sync-types-incremental) | [Document level security](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-dls.html) | Source code |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [Azure Blob](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-azure-blob.html) | **GA** | 8.9+ | - | 8.11+ | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/azure_blob_storage.py) |
| [Box](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-box.html) | **Preview** | 8.14+ | - | - | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/box.py) |
| [Confluence Cloud](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-confluence.html) | **GA** | 8.9+ | 8.9+ | 8.11+ | 8.13+ | 8.10 | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/confluence.py) |
| [Confluence Data Center](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-confluence.html) | **Preview** | 8.13+ | 8.13+ | 8.13+ | 8.13+ | 8.14+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/confluence.py) |
| [Confluence Server](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-confluence.html) | **GA** | 8.9+ | 8.9+ | 8.11+ | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/confluence.py) |
| [Dropbox](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-dropbox.html) | **GA** | 8.10+ | - | 8.11+ | 8.13+ | 8.12+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/dropbox.py) |
| [Exchange Server](https://www.elastic.co/docs/reference/search-connectors/es-connectors-exchange-server) | **GA** | 9.6+ | - | 9.6+ | 9.6+ | 9.6+ | [View code](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/exchange_server) |
| [GitHub Enterprise Cloud/Server](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-github.html) | **GA** | 8.11+ | 8.10+ | 8.11+ | 8.13+ | 8.12+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/github.py) |
| [Gmail](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-gmail.html) | **GA** | 8.13+ | - | - | 8.13+ | 8.10+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/gmail.py) |
| [Google Cloud Storage](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-google-cloud.html) | **GA** | 8.12+ | - | 8.11+ | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/google_cloud_storage.py) |
| [Google Drive](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-google-drive.html) | **GA** | 8.11+ | - | 8.11+ | 8.13+ | 8.10+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/google_drive.py) |
| [GraphQL](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-graphql.html) | **Preview** | - | - | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/graphql.py) |
| [Jira Cloud](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-jira.html) | **GA** | 8.9+ | 8.9+ | 8.11+ | 8.13+ | 8.10+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/jira.py) |
| [Jira Data Center](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-jira.html) | **Preview** | 8.13+ | 8.13+ | 8.13+ | 8.13+ | 8.13+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/jira.py) |
| [Jira Server](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-jira.html) | **GA** | 8.9+ | 8.9+ | 8.11+ | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/jira.py) |
| [MongoDB](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-mongodb.html) | **GA** | 8.8 | 8.8 native/8.12 self-managed | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/mongo.py) |
| [Microsoft SQL Server](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-ms-sql.html) | **GA** | 8.8+ | 8.11+ | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/mssql.py) |
| [MySQL](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-mysql.html) | **GA** | 8.5+ | 8.8+ | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/mysql.py) |
| [Network drive](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-network-drive.html) | **GA** | 8.9+ | 8.10+ | 8.14+ | 8.13+ | 8.11+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/network_drive.py) |
| [Notion](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-notion.html) | **GA** | 8.14+ | 8.14+ | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/notion.py) |
| [OneDrive](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-onedrive.html) | **GA** | 8.11+ | 8.11+ | 8.11+ | 8.13+ | 8.11+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/onedrive.py) |
| [Opentext Documentum](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-opentext.html) | **Example** | n/a | n/a | n/a | n/a | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/opentext_documentum.py) |
| [Oracle](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-oracle.html) | **GA** | 8.12+ | - | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/oracle.py) |
| [Outlook](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-outlook.html) | **GA** (**Deprecated**, see [below](#outlook-deprecation)) | 8.13+ | - | 8.11+ | 8.13+ | 8.14+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/outlook.py) |
| [Outlook Cloud](https://www.elastic.co/docs/reference/search-connectors/es-connectors-outlook-cloud) | **GA** | - | - | 9.7+ | 9.7+ | 9.7+ | [View code](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/outlook_cloud) |
| [PostgreSQL](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-postgresql.html) | **GA** | 8.8+ | 8.11+ | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/postgresql.py) |
| [Redis](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-redis.html) | **Preview** | - | - | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/redis.py) |
| [Amazon S3](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-s3.html) | **GA** | 8.12+ | 8.12+ | 8.11+ | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/s3.py) |
| [Salesforce](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-salesforce.html) | **GA** | 8.12+ | 8.12+ | 8.11+ | 8.13+ | 8.13+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/salesforce.py) |
| [ServiceNow](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-servicenow.html) | **GA** | 8.10+ | 8.10+ | 8.11+ | 8.13+ | 8.13+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/servicenow.py) |
| [Sharepoint Online](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-sharepoint-online.html) | **GA** | 8.9+ | 8.9+ | 8.9+ | 8.9+ | 8.9+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/sharepoint_online.py) |
| [Sharepoint Server](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-sharepoint.html) | **Beta** | 8.15+ | - | 8.11+ | 8.13+ | 8.15+ | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/sharepoint_server.py) |
| [Slack](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-slack.html) | **Preview** | 8.14+ | - | - | - | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/slack.py) |
| [Teams](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-teams.html) | **Preview** | 8.14+ | - | - | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/teams.py) |
| [Zoom](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-zoom.html) | **Preview** | 8.14+ | - | 8.11+ | 8.13+ | - | [View code](https://github.com/elastic/connectors/tree/main/connectors/sources/zoom.py) |

## Outlook deprecation

The Outlook connector (`outlook`) is deprecated. It is frozen (no new features) and remains available only for existing deployments. Do not create new `outlook` connectors. Plan migration as follows:

* **Exchange Online (Microsoft 365)**: the replacement is the Outlook Cloud connector (`outlook_cloud`, Microsoft Graph), available from 9.7. Until you migrate, existing Outlook Cloud mode connectors can keep syncing only while EWS remains enabled in the tenant (see below).
* **On-premises Exchange**: use the Exchange Server connector (`exchange_server`), available now. It syncs the same content with the same configuration as the Outlook connector's "Outlook Server" mode.

The Outlook connector's "Outlook Cloud" mode reads mailboxes through Exchange Web Services (EWS) with the `full_access_as_app` application permission. Microsoft is [retiring EWS in Exchange Online](https://techcommunity.microsoft.com/blog/exchange/exchange-online-ews-your-time-is-almost-up/4492361):

* **Since October 1, 2026**, EWS is turned off for tenants that have not explicitly enabled it. To keep an existing connector syncing until it is migrated, a tenant admin must set `EWSEnabled` to `True` and make sure the connector's Entra application (client) ID is on the `EWSAllowedAppIDs` list.
* **On April 1, 2027**, EWS is permanently turned off in Exchange Online, with no workaround. The "Outlook Cloud" mode stops working on that date.

The "Outlook Server" mode is not affected by the EWS retirement.
