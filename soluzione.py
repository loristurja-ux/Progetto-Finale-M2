"""Eseguire dalla cartella contenente data_local: python soluzione.py batch|stream"""
import argparse
from pathlib import Path


def ingestion(base):
    import pandas as pd
    import dask.dataframe as dd
    files = sorted((base / 'json').glob('*.jsonl'))
    if not files:
        raise FileNotFoundError('Eseguire prima generator.py: nessun JSONL trovato')
    totale = 0.0
    for file in files:
        frame = pd.read_json(file, lines=True)
        totale += frame['amount'].sum()
        del frame
    print(f'Totale Pandas: {totale:.2f}')
    # Lazy: la lettura e le aggregazioni vengono eseguite con compute().
    vendite = dd.read_json(str(base / 'json' / '*.jsonl'), lines=True)
    print(vendite.groupby('payment_type')['amount'].mean().compute())


def batch(base, spark):
    from pyspark.sql import functions as F
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import seaborn as sns
    parquet = base / 'parquet'
    transactions = spark.read.parquet(str(parquet / 'transactions_batch_*.parquet'))
    products = spark.read.parquet(str(parquet / 'products.parquet'))
    regions = spark.read.parquet(str(parquet / 'regions.parquet'))
    clean = (transactions.join(F.broadcast(products.select('product_id', 'category')), 'product_id')
             .join(F.broadcast(regions), 'region_id')
             .select('transaction_id', 'region_name', 'category',
                     F.col('amount').cast('decimal(18,2)').alias('amount'), 'year'))
    # errorifexists evita di sovrascrivere un risultato precedente.
    clean.write.mode('errorifexists').partitionBy('year').parquet(str(base / 'processed_sales'))
    report = (clean.groupBy('category').agg(F.sum('amount').alias('fatturato'))
              .orderBy(F.desc('fatturato')).toPandas())
    report['fatturato'] = report['fatturato'].astype(float)
    fig, ax = plt.subplots(figsize=(10, 6))
    sns.barplot(data=report, x='category', y='fatturato', ax=ax, color='steelblue')
    ax.set(title='MegaShop — Fatturato per categoria', xlabel='Categoria', ylabel='Fatturato')
    fig.tight_layout()
    fig.savefig(base / 'fatturato_per_categoria.png', dpi=160)
    plt.close(fig)
    print(report.to_string(index=False))


def stream(base, spark):
    from pyspark.sql.types import StructType, StructField, LongType
    from pyspark.sql import functions as F
    schema = StructType([StructField('region_id', LongType(), True)])
    regions = spark.read.parquet(str(base / 'parquet' / 'regions.parquet'))
    incoming = (spark.readStream.schema(schema).option('maxFilesPerTrigger', 1)
                .option('pathGlobFilter', '*.jsonl').json(str(base / 'json')))
    counts = (incoming.join(F.broadcast(regions), 'region_id')
              .groupBy('region_name').count())
    query = (counts.writeStream.format('console').outputMode('complete')
             .option('truncate', False).option('numRows', 20)
             .option('checkpointLocation', str(base / 'checkpoints' / 'region_counts'))
             .trigger(processingTime='5 seconds').start())
    query.awaitTermination()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['batch', 'stream'])
    parser.add_argument('--base', default='data_local')
    args = parser.parse_args()
    base = Path(args.base).resolve()
    if args.mode == 'batch':
        ingestion(base)
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master('local[*]').appName('MegaShop').getOrCreate()
    spark.conf.set('spark.sql.shuffle.partitions', '8')
    try:
        batch(base, spark) if args.mode == 'batch' else stream(base, spark)
    finally:
        spark.stop()
