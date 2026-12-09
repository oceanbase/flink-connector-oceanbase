# Flink Connector OceanBase

[English](flink-connector-oceanbase.md) | 简体中文

本项目是一个 OceanBase 的 Flink Connector，可以在 Flink 中通过 JDBC 驱动从 OceanBase 读取数据或将数据写入到 OceanBase，支持 MySQL 和 Oracle 兼容模式。

## 开始上手

您可以在 [Releases 页面](https://github.com/oceanbase/flink-connector-oceanbase/releases) 或者 [Maven 中央仓库](https://central.sonatype.com/artifact/com.oceanbase/flink-connector-oceanbase) 找到正式的发布版本。

```xml
<dependency>
    <groupId>com.oceanbase</groupId>
    <artifactId>flink-connector-oceanbase</artifactId>
    <version>${project.version}</version>
</dependency>
```

如果你想要使用最新的快照版本，可以通过配置 Maven 快照仓库来指定：

```xml
<dependency>
    <groupId>com.oceanbase</groupId>
    <artifactId>flink-connector-oceanbase</artifactId>
    <version>${project.version}</version>
</dependency>

<repositories>
    <repository>
        <id>sonatype-snapshots</id>
        <name>Sonatype Snapshot Repository</name>
        <url>https://s01.oss.sonatype.org/content/repositories/snapshots/</url>
        <snapshots>
            <enabled>true</enabled>
        </snapshots>
    </repository>
</repositories>
```

您也可以通过源码构建的方式获得程序包。

```shell
git clone https://github.com/oceanbase/flink-connector-oceanbase.git
cd flink-connector-oceanbase
mvn clean package -DskipTests
```

### SQL JAR

要直接通过 Flink SQL 使用此连接器，您需要下载名为`flink-sql-connector-oceanbase-${project.version}.jar`的包含所有依赖的 jar 文件：

- 正式版本：https://repo1.maven.org/maven2/com/oceanbase/flink-sql-connector-oceanbase
- 快照版本：https://s01.oss.sonatype.org/content/repositories/snapshots/com/oceanbase/flink-sql-connector-oceanbase

本项目内置了 MySQL 驱动 8.0.28，对于想使用 OceanBase JDBC 驱动的 OceanBase 数据库企业版的用户，需要手动引入以下依赖：

<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">依赖名称</th>
        <th class="text-left">说明</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><a href="https://mvnrepository.com/artifact/com.oceanbase/oceanbase-client/2.4.9">com.oceanbase:oceanbase-client:2.4.9</a></td>
        <td>用于连接到 OceanBase 数据库企业版。</td>
      </tr>
    </tbody>
</table>
</div>

### 示例

#### Source（读取）

##### 准备

在 OceanBase 数据库 MySQL 模式下的 test 库中创建源表 t_source 并插入一些数据。

```mysql
USE test;
CREATE TABLE `t_source`
(
  `id`       int(10) NOT NULL,
  `username` varchar(20) DEFAULT NULL,
  `score`    int(10)     DEFAULT NULL,
  PRIMARY KEY (`id`)
);
INSERT INTO t_source VALUES (1, 'Tom', 99), (2, 'Jerry', 88), (3, 'Alice', 95);
```

##### Flink SQL 示例

将需要用到的依赖的 JAR 文件放到 Flink 的 lib 目录下，之后通过 SQL Client 在 Flink 中创建源表。

```sql
CREATE TABLE t_source
(
    id       INT,
    username VARCHAR,
    score    INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'oceanbase',
    'url' = 'jdbc:mysql://127.0.0.1:2881/test',
    'schema-name' = 'test',
    'table-name' = 't_source',
    'username' = 'root@test#obcluster',
    'password' = 'pswd',
    'compatible-mode' = 'MySQL',
    'split-size' = '8192',
    'fetch-size' = '1024'
);
```

查询源表数据。

```sql
SELECT * FROM t_source;
```

对于 OceanBase 数据库企业版 Oracle 模式的用户，必须使用 OceanBase JDBC 驱动（不支持 MySQL 驱动），并指定 `url` 和 `compatible-mode`。

```sql
CREATE TABLE t_source
(
    id       INT,
    username VARCHAR,
    score    INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'oceanbase',
    'url' = 'jdbc:oceanbase://127.0.0.1:2881/SYS',
    'driver-class-name' = 'com.oceanbase.jdbc.Driver',
    'schema-name' = 'SYS',
    'table-name' = 'T_SOURCE',
    'compatible-mode' = 'Oracle',
    'username' = 'SYS@test#obcluster',
    'password' = 'pswd',
    'split-size' = '8192',
    'fetch-size' = '1024'
);
```

#### Sink（写入）

##### 准备

在 OceanBase 数据库 MySQL 模式下的 test 库中创建目的表 t_sink。

```mysql
USE test;
CREATE TABLE `t_sink`
(
  `id`       int(10) NOT NULL,
  `username` varchar(20) DEFAULT NULL,
  `score`    int(10)     DEFAULT NULL,
  PRIMARY KEY (`id`)
);
```

##### Flink SQL 示例

将需要用到的依赖的 JAR 文件放到 Flink 的 lib 目录下，之后通过 SQL Client 在 Flink 中创建目的表。

```sql
CREATE TABLE t_sink
(
    id       INT,
    username VARCHAR,
    score    INT,
    PRIMARY KEY (id) NOT ENFORCED
) with (
    'connector' = 'oceanbase',
    'url' = 'jdbc:mysql://127.0.0.1:2881/test',
    'schema-name' = 'test',
    'table-name' = 't_sink',
    'username' = 'root@test#obcluster',
    'password' = 'pswd',
    'druid-properties' = 'druid.initialSize=10;druid.maxActive=100;',
    'buffer-flush.interval' = '1s',
    'buffer-flush.buffer-size' = '5000',
    'max-retries' = '3'
    );
```

插入测试数据

```sql
INSERT INTO t_sink
VALUES (1, 'Tom', 99),
       (2, 'Jerry', 88),
       (1, 'Tom', 89);
```

执行完成后，即可在 OceanBase 中检索验证。

默认情况下，连接器对声明了主键的 Sink 表使用 upsert。需要强制生成普通的 `INSERT INTO`
语句时，在 Sink 表的 `WITH` 配置中增加：

```sql
'sink.write-mode' = 'insert'
```

`insert` 模式只接受纯追加输入，即使 Sink 表声明了主键也是如此。重复主键将由数据库报错。
普通 INSERT 不具备幂等语义，因此对于没有唯一约束的表，任务重试或恢复可能产生重复数据。
手工组装 DataStream Sink 时，需要将相同的写入模式传给
`OceanBaseRowDataSerializationSchema` 的双参数构造器，以便在运行时拒绝非 INSERT 类型的数据。

对于 OceanBase 数据库企业版的用户，需要指定 OceanBase JDBC 驱动对应的 `url` 和 `driver-class-name`。

```sql
CREATE TABLE t_sink
(
    id       INT,
    username VARCHAR,
    score    INT,
    PRIMARY KEY (id) NOT ENFORCED
) with (
    'connector' = 'oceanbase',
    'url' = 'jdbc:oceanbase://127.0.0.1:2881/SYS',
    'driver-class-name' = 'com.oceanbase.jdbc.Driver',
    'schema-name' = 'SYS',
    'table-name' = 'T_SINK',
    'username' = 'SYS@test#obcluster',
    'password' = 'pswd',
    'druid-properties' = 'druid.initialSize=10;druid.maxActive=100;',
    'buffer-flush.interval' = '1s',
    'buffer-flush.buffer-size' = '5000',
    'max-retries' = '3'
    );
```

## 配置项

### 通用配置

<div class="highlight">
    <table class="colwidths-auto docutils">
        <thead>
            <tr>
                <th class="text-left" style="width: 10%">参数名</th>
                <th class="text-left" style="width: 8%">Table API 必需</th>
                <th class="text-left" style="width: 7%">DataStream 必需</th>
                <th class="text-left" style="width: 10%">默认值</th>
                <th class="text-left" style="width: 15%">类型</th>
                <th class="text-left" style="width: 50%">描述</th>
            </tr>
        </thead>
        <tbody>
            <tr>
                <td>url</td>
                <td>是</td>
                <td>是</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>数据库的 JDBC url。</td>
            </tr>
            <tr>
                <td>username</td>
                <td>是</td>
                <td>是</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>连接用户名。</td>
            </tr>
            <tr>
                <td>password</td>
                <td>是</td>
                <td>是</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>连接密码。</td>
            </tr>
            <tr>
                <td>schema-name</td>
                <td>是</td>
                <td>是</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>连接的 schema 名或 db 名。</td>
            </tr>
            <tr>
                <td>table-name</td>
                <td>是</td>
                <td>是</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>表名。</td>
            </tr>
            <tr>
                <td>compatible-mode</td>
                <td>否</td>
                <td>否</td>
                <td>MySQL</td>
                <td>String</td>
                <td>OceanBase 的兼容模式，可选 'MySQL' 或 'Oracle'。</td>
            </tr>
            <tr>
                <td>driver-class-name</td>
                <td>否</td>
                <td>否</td>
                <td>com.mysql.cj.jdbc.Driver</td>
                <td>String</td>
                <td>驱动类名，默认为 'com.mysql.cj.jdbc.Driver'，如果设置了其他值，需要手动引入对应的依赖。</td>
            </tr>
            <tr>
                <td>druid-properties</td>
                <td>否</td>
                <td>否</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>Druid 连接池属性，多个值用分号分隔。</td>
            </tr>
            <tr>
                <td>table.oracle-tenant-case-insensitive</td>
                <td>否</td>
                <td>否</td>
                <td>true</td>
                <td>Boolean</td>
                <td>默认情况下，在 Oracle 租户下，Schema名和列名不区分大小写。</td>
            </tr>
        </tbody>
    </table>
</div>

### Source 配置

<div class="highlight">
    <table class="colwidths-auto docutils">
        <thead>
            <tr>
                <th class="text-left" style="width: 10%">参数名</th>
                <th class="text-left" style="width: 8%">Table API 必需</th>
                <th class="text-left" style="width: 7%">DataStream 必需</th>
                <th class="text-left" style="width: 10%">默认值</th>
                <th class="text-left" style="width: 15%">类型</th>
                <th class="text-left" style="width: 50%">描述</th>
            </tr>
        </thead>
        <tbody>
            <tr>
                <td>split-size</td>
                <td>否</td>
                <td>否</td>
                <td>8192</td>
                <td>Integer</td>
                <td>并行读取时每个分片的行数。</td>
            </tr>
            <tr>
                <td>chunk-key-column</td>
                <td>否</td>
                <td>否</td>
                <td style="word-wrap: break-word;"></td>
                <td>String</td>
                <td>用于分片的列名。MySQL 模式下默认使用主键列，Oracle 模式下默认使用 ROWID。如果不指定，将根据默认策略自动分片。指定的列必须是非空（NOT NULL）列，切片键列中的 NULL 值将被静默排除，不会出现在读取结果中。</td>
            </tr>
            <tr>
                <td>fetch-size</td>
                <td>否</td>
                <td>否</td>
                <td>1024</td>
                <td>Integer</td>
                <td>JDBC 查询每次获取的行数。</td>
            </tr>
        </tbody>
    </table>
</div>

### Sink 配置

<div class="highlight">
    <table class="colwidths-auto docutils">
        <thead>
            <tr>
                <th class="text-left" style="width: 10%">参数名</th>
                <th class="text-left" style="width: 8%">Table API 必需</th>
                <th class="text-left" style="width: 7%">DataStream 必需</th>
                <th class="text-left" style="width: 10%">默认值</th>
                <th class="text-left" style="width: 15%">类型</th>
                <th class="text-left" style="width: 50%">描述</th>
            </tr>
        </thead>
        <tbody>
            <tr>
                <td>sink.write-mode</td>
                <td>否</td>
                <td>否</td>
                <td>upsert</td>
                <td>String</td>
                <td>Sink 写入模式。'upsert' 对有主键的表执行 upsert，对无主键的表执行普通 insert；'insert' 始终执行普通 insert，并且只接受纯追加输入。</td>
            </tr>
            <tr>
                <td>sync-write</td>
                <td>否</td>
                <td>否</td>
                <td>false</td>
                <td>Boolean</td>
                <td>是否开启同步写，设置为 true 时将不使用 buffer 直接写入数据库。</td>
            </tr>
            <tr>
                <td>buffer-flush.interval</td>
                <td>否</td>
                <td>否</td>
                <td>1s</td>
                <td>Duration</td>
                <td>缓冲区刷新周期。设置为 '0' 时将关闭定期刷新。</td>
            </tr>
            <tr>
                <td>buffer-flush.buffer-size</td>
                <td>否</td>
                <td>否</td>
                <td>1000</td>
                <td>Integer</td>
                <td>缓冲区大小。</td>
            </tr>
            <tr>
                <td>max-retries</td>
                <td>否</td>
                <td>否</td>
                <td>3</td>
                <td>Integer</td>
                <td>失败重试次数。</td>
            </tr>
            <tr>
                <td>memstore-check.enabled</td>
                <td>否</td>
                <td>否</td>
                <td>true</td>
                <td>Boolean</td>
                <td>是否开启内存检查。</td>
            </tr>
            <tr>
                <td>memstore-check.threshold</td>
                <td>否</td>
                <td>否</td>
                <td>0.9</td>
                <td>Double</td>
                <td>内存使用的阈值相对最大限制值的比例。</td>
            </tr>
            <tr>
                <td>memstore-check.interval</td>
                <td>否</td>
                <td>否</td>
                <td>30s</td>
                <td>Duration</td>
                <td>内存使用检查周期。</td>
            </tr>
            <tr>
                <td>partition.enabled</td>
                <td>否</td>
                <td>否</td>
                <td>false</td>
                <td>Boolean</td>
                <td>是否启用分区计算功能，按照分区来写数据。仅当 'sync-write' 和 'direct-load.enabled' 都为 false 时生效。</td>
            </tr>
        </tbody>
    </table>
</div>

## 参考信息

[https://issues.apache.org/jira/browse/FLINK-25569](https://issues.apache.org/jira/browse/FLINK-25569)

[https://github.com/apache/flink-connector-jdbc](https://github.com/apache/flink-connector-jdbc)

[https://github.com/oceanbase/obconnector-j](https://github.com/oceanbase/obconnector-j)
