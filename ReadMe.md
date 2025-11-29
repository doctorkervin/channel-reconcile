# 渠道对账系统 — 完整技术方案与 Java 示例项目（含架构、SQL、代码、TDD）

> 文档概览：
> - 整体架构与流程图（文字版）
> - 数据库设计（DDL）
> - Maven 项目结构与 pom 示例
> - 核心 Java 代码：DTO/实体/Repository/Service/Parser/Cleaner/Reconcile/Backfill
> - 单元测试（TDD）示例
> - 部署与运行说明
> - 监控、报警、补账策略与运维建议

---

## 一、整体架构（文字流程）

### ⭐ 引入 MySQL + Kafka + Redis + Hive 的完整处理流程

下面是在保持你现有技术栈（MySQL、Kafka、Redis、Hive）情况下的一套**企业级全流程对账架构**：

#### **1. 渠道账单文件接入（SFTP / OSS / API）**
- 文件先落地到对象存储（OSS / Minio）
- 写入 MySQL 表 `raw_bill_file`
- 通过 Kafka `bill_file_topic` 推送“文件已到达”事件（异步对账）

#### **2. Parser 解析（Kafka 消费者）**
- Kafka 消费者读取 file event → 下载文件 → 解析成 DTO
- 每行账单发布到 `bill_parsed_topic`
- 不需要等待整个文件解析完成，提高实时性

#### **3. Cleaner 清洗（Kafka 消费者 / Stream Processor）**
- 消费 `bill_parsed_topic`
- 做字段校验/转换/金额修正
- 合格数据写入 Redis Stream 或 Kafka `bill_clean_topic`
- 不合格数据写入 MySQL `channel_bill_dirty`

#### **4. 数据写入（Redis + MySQL 双写）**
- 对清洗后的账单：
  - 写入 Redis（方便实时对账、临时缓存）
  - 写入 MySQL `channel_bill_detail`（核心存储）

#### **5. 对账逻辑（Redis 加速 + MySQL 结果入库）**
- 对账服务从 Redis 中按 bill_date/channel 获取账单数据
- Local 交易从 MySQL 读取
- 在内存中进行大批量比对（Redis 加快 IO）
- 结果写入 MySQL `channel_bill_diff`
- 如量非常大，可将本地交易也加载到 Redis Hash 进行对比

#### **6. 账单历史入湖（Hive）**
- 每日账单文件 + 清洗后的结构化数据通过 Flink / Spark / DataX 写入 Hive 表：
  - `ods_bill_raw`（原始）
  - `dwd_bill_clean`（清洗）
  - `dwm_bill_reconcile_result`（对账结果）
- 便于 BI/报表/审计，支持历史回溯（存储周期可长达 3–5 年）

#### **7. 实时差异报警（Kafka + Redis）**
- 对账服务将差异推送到 Kafka `bill_diff_topic`
- 订阅方根据 diff_type 触发钉钉/企业微信告警
- Redis 记录最近 X 小时差异数据，支持 Dashboard 实时展示

#### **8. Backfill 历史对账（MySQL + Hive）**
- 历史补账通过 Hive 批处理回查（大规模数据）
- 若发现账单文件缺失或解析错误，可从 Hive 反向回灌 MySQL 做二次对账

1. 外部渠道（SFTP / HTTPS / OSS / MQ）推送或由系统拉取账单文件
2. File Fetcher 拉取文件并保存 raw 到对象存储 + `raw_bill_file` 表
3. Parser 按渠道解析文件，输出 `ChannelBillDTO`
4. Cleaner 对 DTO 做字段校验、状态映射、金额/时间转换。不合格写入 `channel_bill_dirty`
5. 标准化数据写入 `channel_bill_detail`（支持幂等）
6. Reconciliation Engine 将 `channel_bill_detail` 与本地 `trade_order` 做匹配，生成 `channel_bill_diff`
7. 报警/通知（钉钉/Slack/邮件）与 Dashboard 展示
8. Backfill：按日期/渠道重新跑历史账单（幂等）

---

## 二、数据库设计（MySQL 示例 DDL）

```sql
-- 原始账单文件记录
CREATE TABLE raw_bill_file (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  channel VARCHAR(64) NOT NULL,
  filename VARCHAR(255) NOT NULL,
  bill_date DATE NOT NULL,
  storage_path VARCHAR(512),
  status VARCHAR(32) DEFAULT 'NEW',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- 清洗后标准化账单明细
CREATE TABLE channel_bill_detail (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  channel VARCHAR(64) NOT NULL,
  order_id VARCHAR(128) NOT NULL,
  channel_order_id VARCHAR(128),
  amount DECIMAL(18,4) NOT NULL,
  pay_amount DECIMAL(18,4),
  status INT,
  pay_time DATETIME,
  bill_date DATE NOT NULL,
  raw_line TEXT,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uk_channel_order (channel, order_id)
);

-- 脏数据表
CREATE TABLE channel_bill_dirty (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  channel VARCHAR(64),
  bill_date DATE,
  raw_text TEXT,
  reason VARCHAR(512),
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- 差异表
CREATE TABLE channel_bill_diff (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  channel VARCHAR(64),
  bill_date DATE,
  order_id VARCHAR(128),
  diff_type VARCHAR(64),
  local_amount DECIMAL(18,4),
  channel_amount DECIMAL(18,4),
  local_status INT,
  channel_status INT,
  remark TEXT,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- 本地交易示意表（已有系统表，示例）
CREATE TABLE trade_order (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_id VARCHAR(128) NOT NULL,
  amount DECIMAL(18,4) NOT NULL,
  pay_amount DECIMAL(18,4),
  status INT,
  pay_time DATETIME,
  bill_date DATE,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uk_order_id (order_id)
);
```

---

## 三、Maven 项目结构（示例）

```
channel-reconcile/
├─ pom.xml
└─ src/
   ├─ main/
   │  ├─ java/com/example/reconcile/
   │  │  ├─ Application.java
   │  │  ├─ config/
   │  │  ├─ controller/
   │  │  ├─ dto/
   │  │  ├─ entity/
   │  │  ├─ repository/
   │  │  ├─ service/
   │  │  │  ├─ fetcher/
   │  │  │  ├─ parser/
   │  │  │  ├─ cleaner/
   │  │  │  ├─ reconcile/
   │  │  │  └─ backfill/
   │  │  └─ util/
   │  └─ resources/
   │     ├─ application.yml
   │     └─ bill-samples/
   └─ test/
      └─ java/com/example/reconcile/
         └─ // 单元测试
```

### pom.xml 关键依赖示例

```xml
<project ...>
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.example</groupId>
  <artifactId>channel-reconcile</artifactId>
  <version>0.0.1-SNAPSHOT</version>
  <properties>
    <java.version>17</java.version>
    <spring.boot.version>3.1.6</spring.boot.version>
  </properties>
  <dependencies>
    <!-- Spring Boot -->
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-jdbc</artifactId>
    </dependency>
    <dependency>
      <groupId>org.mybatis.spring.boot</groupId>
      <artifactId>mybatis-spring-boot-starter</artifactId>
      <version>3.0.0</version>
    </dependency>
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
    </dependency>
    <dependency>
      <groupId>org.apache.commons</groupId>
      <artifactId>commons-csv</artifactId>
    </dependency>
    <dependency>
      <groupId>org.apache.poi</groupId>
      <artifactId>poi-ooxml</artifactId>
    </dependency>
    <!-- Test -->
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-test</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.mockito</groupId>
      <artifactId>mockito-core</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>
</project>
```

---

## 四、核心代码（重要类与示例实现）

> 说明：下面代码为示例骨架，已包含接口与关键实现点，便于直接复制到工程并完善。

### 1) 标准 DTO: `ChannelBillDTO`

```java
package com.example.reconcile.dto;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

public class ChannelBillDTO {
    private String channel;
    private String orderId;
    private String channelOrderId;
    private BigDecimal amount;
    private BigDecimal payAmount;
    private Integer status; // 统一的支付状态枚举
    private LocalDateTime payTime;
    private LocalDate billDate;
    private String rawLine;
    // getters/setters
}
```

### 2) File Fetcher 接口与示例实现

```java
public interface BillFileFetcher {
    List<File> fetch(LocalDate billDate) throws IOException;
}

// 示例：SftpFetcher / HttpFetcher / OssFetcher
```

### 3) Parser 接口与 CSV 实现（使用 Apache Commons CSV）

```java
public interface BillParser {
    List<ChannelBillDTO> parse(File file) throws IOException;
}

public class CsvBillParser implements BillParser {
    @Override
    public List<ChannelBillDTO> parse(File file) throws IOException {
        List<ChannelBillDTO> res = new ArrayList<>();
        try (Reader in = new FileReader(file)) {
            Iterable<CSVRecord> records = CSVFormat.DEFAULT
                    .withFirstRecordAsHeader()
                    .parse(in);
            for (CSVRecord r : records) {
                ChannelBillDTO dto = new ChannelBillDTO();
                dto.setOrderId(r.get("order_id"));
                dto.setChannelOrderId(r.get("channel_order_id"));
                dto.setAmount(new BigDecimal(r.get("amount")));
                dto.setPayTime(LocalDateTime.parse(r.get("pay_time")));
                dto.setBillDate(LocalDate.parse(r.get("bill_date")));
                dto.setRawLine(r.toString());
                res.add(dto);
            }
        }
        return res;
    }
}
```

### 4) Cleaner（清洗）示例

```java
public class BillCleaner {
    public static class CleanResult {
        List<ChannelBillDTO> clean; List<DirtyRecord> dirty;
    }

    public CleanResult clean(List<ChannelBillDTO> raw) {
        CleanResult r = new CleanResult();
        r.clean = new ArrayList<>(); r.dirty = new ArrayList<>();
        for (ChannelBillDTO dto : raw) {
            String reason = validate(dto);
            if (reason != null) {
                r.dirty.add(new DirtyRecord(dto.getRawLine(), reason));
            } else {
                // 标准化状态映射
                dto.setStatus(mapStatus(dto));
                r.clean.add(dto);
            }
        }
        return r;
    }

    private String validate(ChannelBillDTO d) {
        if (d.getOrderId() == null || d.getOrderId().isEmpty()) return "orderId empty";
        if (d.getAmount() == null) return "amount empty";
        if (d.getAmount().signum() < 0) return "amount negative";
        return null;
    }
}
```

### 5) Repository 层（MyBatis 示例 mapper）

```xml
<!-- ChannelBillMapper.xml (insert ignore for idempotency) -->
<insert id="insertIgnore" parameterType="com.example.reconcile.entity.ChannelBillDetail">
  INSERT INTO channel_bill_detail(channel, order_id, channel_order_id, amount, pay_amount, status, pay_time, bill_date, raw_line)
  VALUES (#{channel}, #{orderId}, #{channelOrderId}, #{amount}, #{payAmount}, #{status}, #{payTime}, #{billDate}, #{rawLine})
  ON DUPLICATE KEY UPDATE updated_at=NOW();
</insert>
```

### 6) Reconciliation Engine（关键对账逻辑）

```java
public class ReconcileService {
    // 注入 mapper / repository
    public void reconcile(LocalDate billDate, String channel) {
        List<ChannelBillDetail> bills = billMapper.findByBillDateAndChannel(billDate, channel);
        List<TradeOrder> local = tradeOrderMapper.findByBillDate(billDate);

        Map<String, TradeOrder> localMap = local.stream()
           .collect(Collectors.toMap(TradeOrder::getOrderId, Function.identity()));

        for (ChannelBillDetail bill : bills) {
            TradeOrder t = localMap.get(bill.getOrderId());
            if (t == null) {
                diffMapper.insert(buildDiff(bill, null, "MISSING_FROM_LOCAL"));
            } else {
                if (t.getAmount().compareTo(bill.getAmount()) != 0) {
                    diffMapper.insert(buildDiff(bill, t, "AMOUNT_NOT_MATCH"));
                }
                if (!Objects.equals(t.getStatus(), bill.getStatus())) {
                    diffMapper.insert(buildDiff(bill, t, "STATUS_NOT_MATCH"));
                }
            }
        }

        // 找出本地有但渠道无的订单
        Set<String> billOrderIds = bills.stream().map(ChannelBillDetail::getOrderId).collect(Collectors.toSet());
        for (TradeOrder t : local) {
            if (!billOrderIds.contains(t.getOrderId())) {
                diffMapper.insert(buildDiff(null, t, "MISSING_FROM_CHANNEL"));
            }
        }
    }
}
```

### 7) Backfill（历史补账）

```java
public class BackfillService {
    public void backfill(LocalDate start, LocalDate end, String channel) {
        for (LocalDate d = start; !d.isAfter(end); d = d.plusDays(1)) {
            // 幂等策略：删除旧的 channel_bill_detail & channel_bill_diff（或标记为 REPROCESS）
            cleanupForDate(d, channel);
            // 拉取文件 -> 解析 -> 清洗 -> 写库 -> 对账
            List<File> files = fetcher.fetch(d);
            for (File f : files) {
                List<ChannelBillDTO> parsed = parser.parse(f);
                CleanResult cr = cleaner.clean(parsed);
                writeClean(cr.clean);
                reconcileService.reconcile(d, channel);
            }
        }
    }
}
```

---

## 五、TDD 单元测试建议（示例）

- Parser 测试：用小型 CSV/JSON/Excel 样例文件，覆盖空字段、格式错误、时间解析
- Cleaner 测试：覆盖金额为负、NULL、状态映射异常
- ReconcileService 测试：构造本地订单 & 渠道账单的多种组合场景，断言生成的 diff 数量与类型

示例（JUnit + Mockito）

```java
class CsvBillParserTest {
    @Test
    void parse_validFile_success() throws Exception {
        File f = new File("src/test/resources/bill-samples/sample1.csv");
        CsvBillParser p = new CsvBillParser();
        List<ChannelBillDTO> res = p.parse(f);
        assertEquals(3, res.size());
        assertEquals("order123", res.get(0).getOrderId());
    }
}
```

---

## 六、报警与 Dashboard

- 每日对账任务完成后，计算对账成功率：`(total - diffCount) / total`。
- 触发阈值：若对账成功率 < 99.5% 或 漏单数量 > 10 则告警
- 告警内容：日期、渠道、各类差异数量、Top10 漏单示例
- 展示：按日趋势图、渠道分布、差异类型占比

---

## 七、运维 & 设计注意事项

1. **幂等性**：插入账单使用 `ON DUPLICATE KEY` 或 `insert ignore`，Backfill 任务需要可回滚/幂等。
2. **可观测性**：对每一步（fetch/parse/clean/insert/reconcile）记录耗时 & 行数。
3. **性能**：对账时使用批量拉取与内存映射（按 date 分段），避免一次性加载过多历史数据。
4. **安全**：SFTP 的密钥管理，OSS 的 IAM 最小权限。
5. **可扩展**：每个渠道用策略类扩展，配置化字段映射。

---

## 八、如何把示例工程跑起来（快速指南）

1. 克隆工程
2. 修改 `application.yml` 中的 DB 配置
3. 执行 `mvn clean package`
4. 准备样例账单放到 `src/main/resources/bill-samples/`
5. 运行 `Application`，或使用 `mvn spring-boot:run`
6. 查看 `channel_bill_detail` / `channel_bill_diff` 表

---

## 九、未来可选扩展（路线图）

- 引入流处理（Kafka）实现实时对账近实时差异发现
- 界面化差异处理：支持人工确认/备注/驱动补单
- 智能匹配：当 order_id 不一致时通过多字段（amount+time+user）做 fuzzy match
- 对账报告导出（CSV/Excel/PDF）

---

## 十、我为你准备的文件清单（可直接生成为示例项目）

- `pom.xml`
- `src/main/java/.../Application.java`
- DTO，Entity，Mapper XML，Repository 接口
- `fetcher`：SftpFetcher（骨架），HttpFetcher（骨架）
- `parser`：CsvBillParser, JsonBillParser（骨架）
- `cleaner`：BillCleaner
- `service`：ReconcileService, BackfillService
- `test`：示例 Test 文件与样例 CSV

---

### 结语
文档中是完整的方案与示例骨架，覆盖从文件接入到历史补账的全流程。你可以告诉我：

- 是否需要我把示例工程以 ZIP 的形式打包并提供下载？
- 需要我把某个渠道（例如：某个真实渠道的 CSV 格式）做成完整可运行的实现吗？

我可以继续把文档里的代码转成真实可运行的项目并打包。

