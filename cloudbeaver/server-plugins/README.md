# Patched CloudBeaver server plugins

These two jars are bind-mounted over the image's copies by `docker-compose.yml`
to enable the **bundled-but-unlisted StarRocks driver** (the only one whose tree
shows all StarRocks external catalogs — databricks_uc, lakekeeper_local,
delta_federation, postgres_local, risingwave — like desktop DBeaver).

Image: `dbeaver/cloudbeaver:latest`, build `202611300933` (CloudBeaver CE 26.3.0,
pulled 2026-12-05). Both patches strip the jars' DBeaver signature files
(`META-INF/DBEAVER.SF`/`.RSA`) — a modified signed jar would fail OSGi
verification — and keep only the main manifest section.

1. `io.cloudbeaver.resources.drivers.base_1.0.159.202611300933.jar`
   A resources-only bundle (manifest + plugin.xml, no code). Its plugin.xml
   declares which drivers the web UI exposes via the `io.cloudbeaver.driver`
   extension point; the patch adds `<driver id="starrocks:starrocks"/>` to
   the existing list. (The driver itself lives in the already-bundled
   `org.jkiss.dbeaver.ext.starrocks` plugin — it just isn't listed.)

2. `org.jkiss.dbeaver.ext.starrocks_1.0.13.202611300933.jar`
   The driver plugin. Stock, its library entry points at Maven Central
   (`maven:/com.starrocks:starrocks-connector-j:RELEASE[1.1.2]`), which
   CloudBeaver never resolves at boot (all bundled drivers use local paths
   instead; the one stock maven-path driver, legacy ClickHouse, fails the
   same way). The patch points the library at the local path
   `drivers/starrocks/starrocks`, resolved relative to `/opt/cloudbeaver` —
   i.e. the `cloudbeaver/drivers/starrocks/` tree in this repo, which holds
   `starrocks-connector-j-1.1.2.jar` (copied from desktop DBeaver's driver
   cache).

## Upgrading the image

A new `dbeaver/cloudbeaver` image will ship different jar filenames/versions;
the bind-mounts won't match and the StarRocks driver silently reverts to
unlisted (the MySQL-driver fallback still works). To re-patch:

1. Extract `plugin.xml` from the new image's `io.cloudbeaver.resources.drivers.base`
   jar, add `<driver id="starrocks:starrocks"/>` inside the
   `io.cloudbeaver.driver` extension, rebuild the jar with
   `META-INF/MANIFEST.MF` first and without signature files.
2. Extract the new `org.jkiss.dbeaver.ext.starrocks` jar, change its
   `<file type="jar" path="maven:/com.starrocks:starrocks-connector-j:..."/>`
   to `path="drivers/starrocks/starrocks"`, strip signatures, rebuild.
3. Rename the files here + the two mount lines in `docker-compose.yml`.
4. `docker compose up -d --force-recreate cloudbeaver`, then check
   `docker logs cloudbeaver | grep "Available drivers"` ends with `StarRocks`.
