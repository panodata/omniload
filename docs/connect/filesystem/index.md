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
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/deltalake.svg
:height: 80px
:alt:
```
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
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/oss.png
:height: 80px
:alt:
```
+++
Alibaba OSS
::::

::::{grid-item-card}
:link: s3
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/s3.svg
:height: 80px
:alt:
```
+++
Amazon S3
::::

::::{grid-item-card}
:link: azure-storage
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/azure-storage.svg
:height: 80px
:alt:
```
+++
Azure Storage
::::

::::{grid-item-card}
:link: r2
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/r2.svg
:height: 80px
:alt:
```
+++
Cloudflare R2
::::

::::{grid-item-card}
:link: databricks-files
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/databricks.svg
:height: 80px
:alt:
```
+++
Databricks files
::::

::::{grid-item-card}
:link: dropbox
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/dropbox.svg
:height: 80px
:alt:
```
+++
Dropbox
::::

::::{grid-item-card}
:link: google-drive
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/google-drive.png
:height: 80px
:alt:
```
+++
Google Drive
::::

::::{grid-item-card}
:link: gcs
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/google-cloud-storage.svg
:height: 80px
:alt:
```
+++
Google Storage
::::

::::{grid-item-card}
:link: onedrive
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/onedrive.svg
:height: 80px
:alt:
```
+++
OneDrive
::::

::::{grid-item-card}
:link: oracle-oci
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/oracle-oci.svg
:height: 80px
:alt:
```
+++
Oracle Cloud
::::

::::{grid-item-card}
:link: sharepoint
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/sharepoint.svg
:height: 80px
:alt:
```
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
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/file.svg
:height: 80px
:alt:
```
+++
File
::::

::::{grid-item-card}
:link: filesystem
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/filesystem.svg
:height: 80px
:alt:
```
+++
Filesystem
::::

::::{grid-item-card}
:link: ftp
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/ftp.svg
:height: 80px
:alt:
```
+++
FTP
::::

::::{grid-item-card}
:link: hdfs
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/hdfs.svg
:height: 80px
:alt:
```
+++
HDFS
::::

::::{grid-item-card}
:link: http
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/http.svg
:height: 80px
:alt:
```
+++
HTTP
::::

::::{grid-item-card}
:link: nextcloud
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/nextcloud.svg
:height: 80px
:alt:
```
+++
Nextcloud
::::

::::{grid-item-card}
:link: rsync
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/rsync.svg
:height: 80px
:alt:
```
+++
rsync
::::

::::{grid-item-card}
:link: sftp
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/sftp.svg
:height: 80px
:alt:
```
+++
SFTP
::::

::::{grid-item-card}
:link: smb
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/smb.svg
:height: 80px
:alt:
```
+++
SMB
::::

::::{grid-item-card}
:link: webdav
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/webdav.svg
:height: 80px
:alt:
```
+++
WebDAV
::::

::::{grid-item-card}
:link: webhdfs
:link-type: ref
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
```{image} /_static/logo/webhdfs.svg
:height: 80px
:alt:
```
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
