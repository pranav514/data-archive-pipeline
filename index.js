import mysql from "mysql2/promise";
import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3";
import { SNSClient, PublishCommand } from "@aws-sdk/client-sns";
import dotenv from "dotenv";
import zlib from "zlib";
import { stringify } from "csv-stringify/sync";

dotenv.config();

const dbConfig = {
  host: process.env.DB_HOST,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
  port: process.env.DB_PORT ? parseInt(process.env.DB_PORT) : 3306,
};

const s3Bucket = process.env.S3_BUCKET;
const s3Prefix = process.env.S3_PREFIX || "mysql-archive";
const batchSize = process.env.BATCH_SIZE
  ? parseInt(process.env.BATCH_SIZE)
  : 10000;

const s3Client = new S3Client({});
const snsClient = new SNSClient({});

const tables = [
  { name: "row-data", dateColumn: "updatedAt" },   // independent
  { name: "inferances", dateColumn: "updatedAt" }, // child
  { name: "image-obj-keys", dateColumn: "updatedAt" }, // child
  { name: "reports", dateColumn: "createdAt" },    // parent (delete last)
];

async function archiveTable(connection, tableName, dateColumn) {
  let totalRecords = 0;
  let batchNumber = 0;
  let s3Location = null;

  try {
    const cutoffDate = new Date();
    cutoffDate.setDate(cutoffDate.getDate() - 150);
    const cutoffStr = cutoffDate.toISOString().split("T")[0];

    console.log(`📦 Archiving table: ${tableName}, cutoff: ${cutoffStr}`);

    const [rows] = await connection.execute(
      `SELECT * FROM \`${tableName}\` WHERE \`${dateColumn}\` < ? OR  DER BY \`${dateColumn}\``,
      [cutoffStr]
    );

    if (rows.length === 0) {
      console.log(`✅ No records to archive for ${tableName}`);
      return { table: tableName, archived: 0, deleted: 0, s3: null };
    }

    for (let i = 0; i < rows.length; i += batchSize) {
      batchNumber++;
      const batch = rows.slice(i, i + batchSize);

      // Convert to CSV & compress
      const csvData = stringify(batch, { header: true });
      const compressed = zlib.gzipSync(csvData);

      const timestamp = new Date().toISOString().split("T")[0].replace(/-/g, "/");
      const s3Key = `${s3Prefix}/${tableName}/${timestamp}/batch_${String(
        batchNumber
      ).padStart(4, "0")}.csv.gz`;

      await s3Client.send(
        new PutObjectCommand({
          Bucket: s3Bucket,
          Key: s3Key,
          Body: compressed,
          ContentType: "application/gzip",
          Metadata: {
            source_table: tableName,
            archive_date: new Date().toISOString(),
            cutoff_date: cutoffStr,
            record_count: batch.length.toString(),
          },
        })
      );

      totalRecords += batch.length;
      s3Location = `s3://${s3Bucket}/${s3Prefix}/${tableName}/${timestamp}/`;

      console.log(
        `📤 Uploaded batch ${batchNumber} (${batch.length} records) → ${s3Key}`
      );
    }
await connection.execute('SET FOREIGN_KEY_CHECKS = 0');

// At the end of archiveTable function, add:
    // Delete after upload
    const [deleteResult] = await connection.execute(
      `DELETE FROM \`${tableName}\` WHERE \`${dateColumn}\` < ?`,
      [cutoffStr]
    );
await connection.execute('SET FOREIGN_KEY_CHECKS = 1');

    const deletedCount = deleteResult.affectedRows;
    console.log(`🗑️ Deleted ${deletedCount} rows from ${tableName}`);

    return {
      table: tableName,
      archived: totalRecords,
      deleted: deletedCount,
      s3: s3Location,
    };
  } catch (err) {
    console.error(`❌ Error archiving ${tableName}:`, err.message);
    throw err;
  }
}

export const handler = async () => {
  let connection;
  try {
    connection = await mysql.createConnection(dbConfig);

    const summary = [];

    // Run archival sequentially
    for (const { name, dateColumn } of tables) {
      try {
        const result = await archiveTable(connection, name, dateColumn);
        summary.push(result);
      } catch (err) {
        summary.push({
          table: name,
          error: err.message,
        });
      }
    }

    console.log("📊 Archival Summary:", summary);

    // Send SNS if enabled
if (process.env.SNS_TOPIC_ARN) {
  const message = formatEmail(summary);
  await snsClient.send(
    new PublishCommand({
      TopicArn: process.env.SNS_TOPIC_ARN,
      Subject: "✅ Database archival job completed",
      Message: message,
    })
  );
}

    return {
      statusCode: 200,
      body: JSON.stringify({ message: "Archival finished", summary }),
    };
  } catch (err) {
    console.error("❌ Fatal error:", err.message);
    return {
      statusCode: 500,
      body: JSON.stringify({ message: "Archival failed", error: err.message }),
    };
  } finally {
    if (connection) {
      await connection.end();
    }
  }
};

handler();

function formatEmail(summary) {
  let lines = [];
  lines.push("📊 Database Archival Job Report");
  lines.push("====================================\n");

  for (const result of summary) {
    if (result.error) {
      lines.push(
        `❌ Table: ${result.table}\n   Error: ${result.error}\n`
      );
    } else {
      lines.push(
        `✅ Table: ${result.table}\n   Archived: ${result.archived}\n   Deleted: ${result.deleted}\n   S3: ${result.s3 || "N/A"}\n`
      );
    }
    lines.push("------------------------------------");
  }

  lines.push(`\n📅 Completed at: ${new Date().toISOString()}`);

  return lines.join("\n");
}