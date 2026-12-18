(connectors-filesystem)=

# Filesystem

:::{div} sd-text-muted
Local and remote filesystems, object storage, and open table formats.
:::

## Open table formats

Open table formats combine data files with a metadata transaction log that tracks
schema, partitioning, and table versions. They build on columnar data files such
as Apache Parquet to enable reliable access from multiple engines.

:::::{grid} 2 3 3 4
:gutter: 2
:padding: 0

::::{grid-item-card}
:link: deltalake
:link-type: ref
:img-top: /_static/logo/deltalake.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Delta Lake
::::
:::::

## Cloud storage

:::::{grid} 2 3 3 4
:gutter: 2
:padding: 0

::::{grid-item-card}
:link: oss
:link-type: ref
:img-top: /_static/logo/oss.png
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Alibaba OSS
::::

::::{grid-item-card}
:link: s3
:link-type: ref
:img-top: /_static/logo/s3.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Amazon S3
::::

::::{grid-item-card}
:link: azure-storage
:link-type: ref
:img-top: /_static/logo/azure-storage.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Azure Storage
::::

::::{grid-item-card}
:link: r2
:link-type: ref
:img-top: /_static/logo/r2.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Cloudflare R2
::::

::::{grid-item-card}
:link: databricks-files
:link-type: ref
:img-top: /_static/logo/databricks.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Databricks files
::::

::::{grid-item-card}
:link: dropbox
:link-type: ref
:img-top: /_static/logo/dropbox.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Dropbox
::::

::::{grid-item-card}
:link: google-drive
:link-type: ref
:img-top: /_static/logo/google-drive.png
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Google Drive
::::

::::{grid-item-card}
:link: gcs
:link-type: ref
:img-top: /_static/logo/google-cloud-storage.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Google Storage
::::

::::{grid-item-card}
:link: onedrive
:link-type: ref
:img-top: /_static/logo/onedrive.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
OneDrive
::::

::::{grid-item-card}
:link: oracle-oci
:link-type: ref
:img-top: /_static/logo/oracle-oci.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Oracle Cloud
::::

::::{grid-item-card}
:link: sharepoint
:link-type: ref
:img-top: /_static/logo/sharepoint.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
SharePoint
::::
:::::

## Filesystems and protocols

:::::{grid} 2 3 3 4
:gutter: 2
:padding: 0

::::{grid-item-card}
:link: file
:link-type: ref
:img-top: /_static/logo/file.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
File
::::

::::{grid-item-card}
:link: filesystem
:link-type: ref
:img-top: /_static/logo/filesystem.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Filesystem
::::

::::{grid-item-card}
:link: ftp
:link-type: ref
:img-top: /_static/logo/ftp.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
FTP
::::

::::{grid-item-card}
:link: hdfs
:link-type: ref
:img-top: /_static/logo/hdfs.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
HDFS
::::

::::{grid-item-card}
:link: http
:link-type: ref
:img-top: /_static/logo/http.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
HTTP
::::

::::{grid-item-card}
:link: nextcloud
:link-type: ref
:img-top: /_static/logo/nextcloud.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Nextcloud
::::

::::{grid-item-card}
:link: rsync
:link-type: ref
:img-top: /_static/logo/rsync.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
rsync
::::

::::{grid-item-card}
:link: sftp
:link-type: ref
:img-top: /_static/logo/sftp.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
SFTP
::::

::::{grid-item-card}
:link: smb
:link-type: ref
:img-top: /_static/logo/smb.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
SMB
::::

::::{grid-item-card}
:link: webdav
:link-type: ref
:img-top: /_static/logo/webdav.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
WebDAV
::::

::::{grid-item-card}
:link: webhdfs
:link-type: ref
:img-top: /_static/logo/webhdfs.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
WebHDFS
::::
:::::

```{toctree}
:maxdepth: 1
:hidden:
:glob:
*
```
