package com.cmp.tool;

import com.cmp.tool.dto.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.*;
import static org.apache.spark.sql.functions.*;

import java.io.Serializable;
import java.util.*;

public class ThreeWayCompareJob {

    public static void main(String[] args) throws Exception {
        String configPath = getArg(args, "--config");
        if (configPath == null) {
            throw new IllegalArgumentException("missing --config");
        }

        SparkSession spark = SparkSession.builder()
                .appName("ThreeWayCompareJob")
                .getOrCreate();

        String json = readWholeText(spark, configPath);
        TaskConfig config = new ObjectMapper().readValue(json, TaskConfig.class);

        Dataset<Row> baseRaw = readCsv(spark, config.getSources().get("base").getPath());
        Dataset<Row> rpRaw = readCsv(spark, config.getSources().get("rp").getPath());
        Dataset<Row> cmdbRaw = readCsv(spark, config.getSources().get("cmdb").getPath());

        Dataset<Row> baseStd = standardize(spark, baseRaw, config, "base");
        Dataset<Row> rpStd = standardize(spark, rpRaw, config, "rp");
        Dataset<Row> cmdbStd = standardize(spark, cmdbRaw, config, "cmdb");

        Dataset<Row> baseDup = buildDuplicateKeyDf(baseStd, "base");
        Dataset<Row> rpDup = buildDuplicateKeyDf(rpStd, "rp");
        Dataset<Row> cmdbDup = buildDuplicateKeyDf(cmdbStd, "cmdb");

        Dataset<Row> duplicateKeyDf = baseDup.unionByName(rpDup).unionByName(cmdbDup);

        CompareOutput output = buildCompareOutput(spark, baseStd, rpStd, cmdbStd, config);

        output.getSummaryDf()
                .coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .csv(config.getOutputSummaryPath());

        output.getDetailDf()
                .coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .csv(config.getOutputDetailPath());

        output.getStatsDf()
                .coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .csv(config.getOutputStatsPath());

        duplicateKeyDf
                .coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .csv(config.getOutputDuplicateKeyPath());

        spark.stop();
    }

    private static String getArg(String[] args, String key) {
        for (int i = 0; i < args.length; i++) {
            if (key.equals(args[i]) && i + 1 < args.length) {
                return args[i + 1];
            }
        }
        return null;
    }

    private static String readWholeText(SparkSession spark, String path) {
        List<String> list = spark.read().textFile(path).collectAsList();
        StringBuilder sb = new StringBuilder();
        for (String s : list) sb.append(s);
        return sb.toString();
    }

    private static Dataset<Row> readCsv(SparkSession spark, String path) {
        return spark.read()
                .option("header", "true")
                .option("inferSchema", "false")
                .option("quote", "\"")
                .option("escape", "\"")
                .csv(path);
    }

    private static Dataset<Row> standardize(SparkSession spark, Dataset<Row> raw, TaskConfig config, String sourceType) {
        SourceConfig sourceConfig = config.getSources().get(sourceType);
        List<Column> selectCols = new ArrayList<Column>();

        Column linkKey = buildLinkKey(sourceConfig.getKeyFields());
        selectCols.add(linkKey.alias("link_key"));
        selectCols.add(linkKey.alias(sourceType + "_key"));

        for (FieldMapping fm : config.getCompareFields()) {
            String field = getSourceField(fm, sourceType);
            if (hasColumn(raw, field)) {
                selectCols.add(normalize(col(field)).alias(fm.getStdField()));
            } else {
                selectCols.add(lit(null).cast(DataTypes.StringType).alias(fm.getStdField()));
            }
        }

        return raw.select(selectCols.toArray(new Column[0]));
    }

    private static Column buildLinkKey(List<String> keyFields) {
        List<Column> cols = new ArrayList<Column>();
        for (String f : keyFields) {
            cols.add(coalesce(trim(col(f).cast("string")), lit("")));
        }
        return concat_ws("||", cols.toArray(new Column[0]));
    }

    private static Column normalize(Column c) {
        return when(c.isNull(), lit(null))
                .otherwise(trim(c.cast("string")));
    }

    private static String getSourceField(FieldMapping fm, String sourceType) {
        if ("base".equals(sourceType)) return fm.getBaseField();
        if ("rp".equals(sourceType)) return fm.getRpField();
        return fm.getCmdbField();
    }

    private static boolean hasColumn(Dataset<Row> ds, String field) {
        if (field == null || field.trim().isEmpty()) return false;
        for (String c : ds.columns()) {
            if (c.equalsIgnoreCase(field)) return true;
        }
        return false;
    }

    private static Dataset<Row> buildDuplicateKeyDf(Dataset<Row> std, String sourceType) {
        return std.groupBy("link_key")
                .count()
                .filter(col("count").gt(1))
                .withColumn("source_type", lit(sourceType))
                .select(
                        col("source_type"),
                        col("link_key"),
                        col("count").alias("duplicate_count")
                );
    }

    private static CompareOutput buildCompareOutput(SparkSession spark,
                                                    Dataset<Row> baseStd,
                                                    Dataset<Row> rpStd,
                                                    Dataset<Row> cmdbStd,
                                                    TaskConfig config) {

        Dataset<Row> allKeys = baseStd.select("link_key")
                .union(rpStd.select("link_key"))
                .union(cmdbStd.select("link_key"))
                .filter(col("link_key").isNotNull())
                .distinct()
                .alias("k");

        Dataset<Row> baseDedup = baseStd.dropDuplicates("link_key").alias("b");
        Dataset<Row> rpDedup = rpStd.dropDuplicates("link_key").alias("r");
        Dataset<Row> cmdbDedup = cmdbStd.dropDuplicates("link_key").alias("c");

        Dataset<Row> joined = allKeys
                .join(baseDedup, col("k.link_key").equalTo(col("b.link_key")), "left")
                .join(rpDedup, col("k.link_key").equalTo(col("r.link_key")), "left")
                .join(cmdbDedup, col("k.link_key").equalTo(col("c.link_key")), "left");

        List<Row> summaryList = new ArrayList<Row>();
        List<Row> detailList = new ArrayList<Row>();

        List<Row> rows = joined.collectAsList();

        long missingCount = 0L;
        long mismatchCount = 0L;
        long allKeyCount = rows.size();

        for (Row row : rows) {
            String linkKey = getFirstNotBlank(
                    getByFieldName(row, "b.link_key"),
                    getByFieldName(row, "r.link_key"),
                    getByFieldName(row, "c.link_key")
            );

            String baseKey = getByFieldName(row, "base_key");
            String rpKey = getByFieldName(row, "rp_key");
            String cmdbKey = getByFieldName(row, "cmdb_key");

            boolean be = notBlank(baseKey);
            boolean re = notBlank(rpKey);
            boolean ce = notBlank(cmdbKey);

            if (!(be && re && ce)) {
                missingCount++;
                summaryList.add(RowFactory.create(
                        config.getModelName(),
                        config.getBizDate(),
                        linkKey,
                        baseKey,
                        rpKey,
                        cmdbKey,
                        "条数不一致",
                        "",
                        0,
                        "【底层】" + (be ? "存在" : "不存在")
                                + "，【RP】" + (re ? "存在" : "不存在")
                                + "，【蓝鲸CMDB】" + (ce ? "存在" : "不存在")
                ));
                continue;
            }

            List<String> diffFieldNames = new ArrayList<String>();
            List<String> diffFieldDetails = new ArrayList<String>();

            for (FieldMapping fm : config.getCompareFields()) {
                String b = getByFieldName(row, "b." + fm.getStdField());
                String r = getByFieldName(row, "r." + fm.getStdField());
                String c = getByFieldName(row, "c." + fm.getStdField());

                if (!Objects.equals(b, r) || !Objects.equals(r, c)) {
                    diffFieldNames.add(fm.getStdField());
                    diffFieldDetails.add(fm.getDisplayName()
                            + "[" + safe(fm.getBaseField()) + "::" + safe(fm.getRpField()) + "::" + safe(fm.getCmdbField()) + "]"
                            + ": 底层=" + safe(b) + ", RP=" + safe(r) + ", 蓝鲸CMDB=" + safe(c));

                    detailList.add(RowFactory.create(
                            config.getModelName(),
                            config.getBizDate(),
                            linkKey,
                            fm.getDisplayName(),
                            fm.getStdField(),
                            fm.getBaseField(),
                            fm.getRpField(),
                            fm.getCmdbField(),
                            b,
                            r,
                            c
                    ));
                }
            }

            if (!diffFieldNames.isEmpty()) {
                mismatchCount++;
                summaryList.add(RowFactory.create(
                        config.getModelName(),
                        config.getBizDate(),
                        linkKey,
                        baseKey,
                        rpKey,
                        cmdbKey,
                        "条数一致，关键字段不一致",
                        join(diffFieldNames, ","),
                        diffFieldNames.size(),
                        join(diffFieldDetails, "; ")
                ));
            }
        }

        StructType summarySchema = new StructType(new StructField[]{
                new StructField("model_name", DataTypes.StringType, true, Metadata.empty()),
                new StructField("biz_date", DataTypes.StringType, true, Metadata.empty()),
                new StructField("link_key", DataTypes.StringType, true, Metadata.empty()),
                new StructField("base_key", DataTypes.StringType, true, Metadata.empty()),
                new StructField("rp_key", DataTypes.StringType, true, Metadata.empty()),
                new StructField("cmdb_key", DataTypes.StringType, true, Metadata.empty()),
                new StructField("diff_result", DataTypes.StringType, true, Metadata.empty()),
                new StructField("diff_fields", DataTypes.StringType, true, Metadata.empty()),
                new StructField("diff_field_count", DataTypes.IntegerType, true, Metadata.empty()),
                new StructField("diff_detail", DataTypes.StringType, true, Metadata.empty())
        });

        StructType detailSchema = new StructType(new StructField[]{
                new StructField("model_name", DataTypes.StringType, true, Metadata.empty()),
                new StructField("biz_date", DataTypes.StringType, true, Metadata.empty()),
                new StructField("link_key", DataTypes.StringType, true, Metadata.empty()),
                new StructField("field_display_name", DataTypes.StringType, true, Metadata.empty()),
                new StructField("std_field", DataTypes.StringType, true, Metadata.empty()),
                new StructField("base_field", DataTypes.StringType, true, Metadata.empty()),
                new StructField("rp_field", DataTypes.StringType, true, Metadata.empty()),
                new StructField("cmdb_field", DataTypes.StringType, true, Metadata.empty()),
                new StructField("base_value", DataTypes.StringType, true, Metadata.empty()),
                new StructField("rp_value", DataTypes.StringType, true, Metadata.empty()),
                new StructField("cmdb_value", DataTypes.StringType, true, Metadata.empty())
        });

        Dataset<Row> summaryDf = spark.createDataFrame(summaryList, summarySchema);
        Dataset<Row> detailDf = spark.createDataFrame(detailList, detailSchema);

        List<Row> statsRows = Collections.singletonList(RowFactory.create(
                config.getTaskNo(),
                config.getModelName(),
                config.getBizDate(),
                baseStd.count(),
                rpStd.count(),
                cmdbStd.count(),
                allKeyCount,
                missingCount,
                mismatchCount
        ));

        StructType statsSchema = new StructType(new StructField[]{
                new StructField("task_no", DataTypes.StringType, true, Metadata.empty()),
                new StructField("model_name", DataTypes.StringType, true, Metadata.empty()),
                new StructField("biz_date", DataTypes.StringType, true, Metadata.empty()),
                new StructField("base_count", DataTypes.LongType, true, Metadata.empty()),
                new StructField("rp_count", DataTypes.LongType, true, Metadata.empty()),
                new StructField("cmdb_count", DataTypes.LongType, true, Metadata.empty()),
                new StructField("all_key_count", DataTypes.LongType, true, Metadata.empty()),
                new StructField("missing_count", DataTypes.LongType, true, Metadata.empty()),
                new StructField("mismatch_count", DataTypes.LongType, true, Metadata.empty())
        });

        Dataset<Row> statsDf = spark.createDataFrame(statsRows, statsSchema);

        CompareOutput output = new CompareOutput();
        output.setSummaryDf(summaryDf);
        output.setDetailDf(detailDf);
        output.setStatsDf(statsDf);
        return output;
    }

    private static String getByFieldName(Row row, String fieldName) {
        try {
            Object obj = row.getAs(fieldName);
            return obj == null ? null : String.valueOf(obj);
        } catch (Exception e) {
            return null;
        }
    }

    private static String getFirstNotBlank(String... arr) {
        for (String s : arr) {
            if (s != null && !s.trim().isEmpty()) {
                return s;
            }
        }
        return null;
    }

    private static boolean notBlank(String s) {
        return s != null && !s.trim().isEmpty();
    }

    private static String safe(String s) {
        return s == null ? "" : s;
    }

    private static String join(List<String> list, String sep) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(sep);
            sb.append(list.get(i));
        }
        return sb.toString();
    }
}
