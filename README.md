# MegaShop — Data Engineering Pipeline

Progetto per l'esame pratico: ingestion con Pandas e Dask, ETL con PySpark, reporting con Seaborn e streaming con Spark Structured Streaming.

## File

- `generator.py`: generatore fornito dal docente, estratto dal testo allegato rimuovendo la copia duplicata.
- `soluzione.py`: implementazione degli esercizi 1–4.
- `requirements.txt`: dipendenze Python.

## Avvio

Servono Python e un JDK compatibile con la versione PySpark installata. Configurare Java nel PATH oppure JAVA_HOME.

```powershell
python -m pip install -r requirements.txt
python generator.py
python soluzione.py batch
```

Attenzione: il generatore elimina e ricrea `data_local`. Il numero di record e la dimensione dei batch sono configurabili nel generatore.

## Pipeline

Il generatore produce 500.000 transazioni, suddivise in cinque batch, e le anagrafiche prodotti, clienti e regioni. I percorsi effettivi differiscono da quelli iniziali della traccia: JSON Lines in `data_local/json/*.jsonl`, Parquet in `data_local/parquet/`.

1. Pandas legge un file alla volta e somma gli importi, mantenendo in memoria un solo file. Dask legge i JSONL con un carattere jolly e calcola con `compute()` la media per metodo di pagamento.
2. Spark unisce transazioni, prodotti e regioni sulle rispettive chiavi. Seleziona transaction_id, region_name, category, amount e year, quindi scrive `data_local/processed_sales`, partizionato per anno. Gli importi sono convertiti in decimali con due cifre. Una destinazione già presente causa un errore per evitare sovrascritture.
3. Spark aggrega il fatturato per categoria; solo il piccolo risultato aggregato passa a Pandas tramite `toPandas()`. Seaborn salva `data_local/fatturato_per_categoria.png`.
4. Structured Streaming legge i file JSONL e stampa i conteggi cumulativi per regione nella console.

## Bonus streaming

```powershell
python soluzione.py stream
```

Elabora anche i file già presenti, un file per micro-batch, poi attende nuovi file. Per simulare nuovi arrivi, aggiungere JSONL con lo stesso schema e nomi univoci alla cartella `data_local/json/`, pubblicando solo file completi. Non rieseguire il generatore durante lo streaming. Il checkpoint in `data_local/checkpoints/region_counts` mantiene lo stato tra riavvii. Interrompere con Ctrl+C.

## Verifiche effettuate

- Sintassi Python verificata.
- Generazione delle 500.000 transazioni completata.
- Ingestion Pandas e aggregazione Dask eseguite.
- ETL Spark, grafico e streaming non ancora verificati in esecuzione.

I dati generati e gli output locali sono esclusi dal repository tramite `.gitignore`; possono essere ricreati con i comandi indicati. Il generatore usa un seed per i campionamenti, ma gli UUID delle transazioni cambiano a ogni esecuzione.

