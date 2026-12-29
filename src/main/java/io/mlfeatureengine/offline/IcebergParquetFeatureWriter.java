package io.mlfeatureengine.offline;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.springframework.stereotype.Component;
import java.io.IOException;
import java.util.Collection;

/** Writes mapped feature events to a single Iceberg-compatible Parquet data file. */
@Component
public class IcebergParquetFeatureWriter {
    private final IcebergFeatureValueSchema schema; private final IcebergFeatureValueMapper mapper;
    public IcebergParquetFeatureWriter(IcebergFeatureValueSchema schema, IcebergFeatureValueMapper mapper) { this.schema = schema; this.mapper = mapper; }
    public WrittenParquetFile write(Table table, OutputFile outputFile, Collection<FeatureValue> values) {
        java.util.Iterator<FeatureValue> iterator = values.iterator(); if (!iterator.hasNext()) throw new IllegalArgumentException("No feature values to write");
        GenericRecord first = mapper.map(iterator.next()); PartitionKey partition = new PartitionKey(table.spec(), schema.schema()); partition.partition(partitionRecord(first));
        java.util.List<Record> rows = new java.util.ArrayList<>(); rows.add(first); while (iterator.hasNext()) rows.add(mapper.map(iterator.next()));
        try (DataWriter<Record> writer = Parquet.writeData(outputFile).forTable(table).schema(schema.schema()).withSpec(table.spec()).withPartition(partition).createWriterFunc(GenericParquetWriter::create).build()) {
            for (Record row : rows) writer.write(row);
            writer.close();
            DataFile dataFile = writer.toDataFile();
            return new WrittenParquetFile(outputFile.location(), writer.length(), dataFile.recordCount(), dataFile);
        } catch (IOException e) { throw new IllegalStateException("Could not write Iceberg Parquet file", e); }
    }
    /** Partition transforms use Iceberg's internal long micros representation; the Parquet writer uses OffsetDateTime. */
    private GenericRecord partitionRecord(GenericRecord value) {
        GenericRecord partitionValue = GenericRecord.create(schema.schema());
        for (org.apache.iceberg.types.Types.NestedField field : schema.schema().columns()) {
            Object fieldValue = value.getField(field.name());
            if (fieldValue instanceof java.time.OffsetDateTime timestamp) fieldValue = micros(timestamp.toInstant());
            partitionValue.setField(field.name(), fieldValue);
        }
        return partitionValue;
    }
    private long micros(java.time.Instant timestamp) { return Math.addExact(Math.multiplyExact(timestamp.getEpochSecond(), 1_000_000L), timestamp.getNano() / 1_000L); }
    public record WrittenParquetFile(String location, long sizeBytes, long recordCount, DataFile dataFile) { }
}
