"""Configuration Hudi commune aux tables Gold de l'Étudiant 2."""


def hudi_options(table_name, record_key, precombine_field, partition_field):
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.keygenerator.class": (
            "org.apache.hudi.keygen.ComplexKeyGenerator"
            if "," in record_key else "org.apache.hudi.keygen.SimpleKeyGenerator"),
        "hoodie.datasource.write.precombine.field": precombine_field,
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.hive_style_partitioning": "true",
    }
