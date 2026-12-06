# Databricks notebook source
# ============================================================
# 🧹 RESET COMPLETO DA LOJA (Tabela + Checkpoint + Schema)
# ============================================================

import shutil
import os

base_path = "/Volumes/workspace/default/arena_esportes"
controle_loja = f"{base_path}/controle/loja"

print("🧹 Resetando a loja completamente...")

# 1. Apagar a tabela
try:
    spark.sql("DROP TABLE IF EXISTS workspace.default.vendas_loja_bronze")
    print("  ✓ Tabela vendas_loja_bronze apagada")
except Exception as e:
    print(f"  ℹ️ Tabela já não existia: {e}")

# 2. Apagar checkpoint
if os.path.exists(f"{controle_loja}/checkpoint"):
    shutil.rmtree(f"{controle_loja}/checkpoint")
    print("  ✓ Checkpoint apagado")

# 3. Apagar schema
if os.path.exists(f"{controle_loja}/schema"):
    shutil.rmtree(f"{controle_loja}/schema")
    print("  ✓ Schema apagado")

# 4. Recriar pastas vazias
os.makedirs(f"{controle_loja}/checkpoint", exist_ok=True)
os.makedirs(f"{controle_loja}/schema", exist_ok=True)
print("  ✓ Pastas recriadas")

print("\n🎯 PRONTO! Agora rode APENAS a Célula 5 (Auto Loader da Loja).")
print("   Ela vai criar a tabela do zero e processar as 71 linhas corretas.")

# COMMAND ----------

# ============================================================
# CÉLULA 1: CONFIGURAÇÃO DE CAMINHOS (VERSÃO BLINDADA)
# ============================================================

# Caminhos base (redefinidos explicitamente)
base_path = "/Volumes/workspace/default/arena_esportes"
cadastros_path = "/Volumes/workspace/default/arena_esportes/cadastros"
entrada_path = "/Volumes/workspace/default/arena_esportes/entrada"
controle_path = "/Volumes/workspace/default/arena_esportes/controle"

# Schema e tabela bronze
catalog = "workspace"
schema = "default"

# Validação: garantir que os caminhos existem
import os
os.makedirs(cadastros_path, exist_ok=True)
os.makedirs(entrada_path, exist_ok=True)
os.makedirs(f"{controle_path}/loja/schema", exist_ok=True)
os.makedirs(f"{controle_path}/loja/checkpoint", exist_ok=True)
os.makedirs(f"{controle_path}/app/schema", exist_ok=True)
os.makedirs(f"{controle_path}/app/checkpoint", exist_ok=True)

print("✓ Caminhos configurados e validados:")
print(f"  Cadastros : {cadastros_path}")
print(f"  Entrada   : {entrada_path}")
print(f"  Controle  : {controle_path}")

# Listar arquivos na pasta de entrada
arquivos = os.listdir(entrada_path)
print(f"\n📂 Arquivos na pasta entrada: {len(arquivos)}")
for f in arquivos:
    print(f"  - {f}")

# COMMAND ----------

# ============================================================
# CÉLULA 2: CADASTRO DE PRODUTOS
# ============================================================

# Ler cadastro de produtos
df_produtos = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(f"{cadastros_path}/produtos.csv")

# Gravar na tabela bronze (modo overwrite)
df_produtos.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.produtos_bronze")

print(f"✓ produtos_bronze criada com {df_produtos.count()} linhas")
display(df_produtos)

# COMMAND ----------

# ============================================================
# CÉLULA 3: CADASTRO DE CLIENTES DA LOJA
# ============================================================

from pyspark.sql.functions import lit

# Ler cadastro de clientes da loja
df_clientes_loja = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(f"{cadastros_path}/clientes_loja.csv")

# Adicionar coluna de procedência
df_clientes_loja = df_clientes_loja.withColumn("fonte", lit("loja"))

# Gravar na bronze
df_clientes_loja.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.clientes_loja_bronze")

print(f"✓ clientes_loja_bronze criada com {df_clientes_loja.count()} linhas")
display(df_clientes_loja)

# COMMAND ----------

# ============================================================
# CÉLULA 4: CADASTRO DE CLIENTES DO APP (JSON)
# ============================================================

# Ler cadastro de clientes do app (JSON)
df_clientes_app = spark.read \
    .format("json") \
    .load(f"{cadastros_path}/clientes_app.json")

# Adicionar coluna de procedência
df_clientes_app = df_clientes_app.withColumn("fonte", lit("app"))

# Gravar na bronze
df_clientes_app.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.clientes_app_bronze")

print(f"✓ clientes_app_bronze criada com {df_clientes_app.count()} linhas")
display(df_clientes_app)

# COMMAND ----------

# ============================================================
# CÉLULA 5: AUTO LOADER - VENDAS DA LOJA
# ============================================================
from pyspark.sql.functions import current_timestamp, lit, col

def processar_stream_loja():
    df_loja_bronze = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", ",")
        .option("cloudFiles.inferColumnTypes", "true") # Opção correta do Auto Loader (substitui inferSchema)
        .option("cloudFiles.schemaLocation", f"{controle_path}/loja/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{entrada_path}/loja_*.csv")
        .withColumn("fonte", lit("loja"))
        .withColumn("arquivo_origem", col("_metadata.file_path"))
        .withColumn("dt_ingestao", current_timestamp())
    )

    query = (df_loja_bronze.writeStream
        .format("delta")
        .option("checkpointLocation", f"{controle_path}/loja/checkpoint")
        .option("mergeSchema", "true") # <-- ESSENCIAL para aceitar a coluna nova na tabela Delta
        .trigger(availableNow=True)
        .outputMode("append")
        .toTable(f"{catalog}.{schema}.vendas_loja_bronze")
    )
    query.awaitTermination() # <-- ESSENCIAL para esperar terminar antes de ir para a próxima célula

# Executa e, se parar por evolução de esquema (nova coluna), roda novamente automaticamente
try:
    processar_stream_loja()
except Exception as e:
    if "UnknownFieldException" in str(e) or "schema" in str(e).lower():
        print("⚠️ Nova coluna detectada em loja! Atualizando esquema e reprocessando...")
        processar_stream_loja()
    else:
        raise e

print("✓ vendas_loja_bronze atualizada com sucesso!")


# COMMAND ----------

# ============================================================
# CÉLULA 6: AUTO LOADER - VENDAS DO APP
# ============================================================
from pyspark.sql.functions import current_timestamp, lit, col

def processar_stream_app():
    df_app_bronze = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", ";")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{controle_path}/app/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{entrada_path}/app_*.csv")
        .withColumn("fonte", lit("app"))
        .withColumn("arquivo_origem", col("_metadata.file_path"))
        .withColumn("dt_ingestao", current_timestamp())
    )

    query = (df_app_bronze.writeStream
        .format("delta")
        .option("checkpointLocation", f"{controle_path}/app/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .outputMode("append")
        .toTable(f"{catalog}.{schema}.vendas_app_bronze")
    )
    query.awaitTermination()

try:
    processar_stream_app()
except Exception as e:
    if "UnknownFieldException" in str(e) or "schema" in str(e).lower():
        print("⚠️ Nova coluna detectada em app! Atualizando esquema e reprocessando...")
        processar_stream_app()
    else:
        raise e

print("✓ vendas_app_bronze atualizada com sucesso!")


# COMMAND ----------

# Contar linhas em cada tabela bronze
loja_count = spark.table(f"{catalog}.{schema}.vendas_loja_bronze").count()
app_count = spark.table(f"{catalog}.{schema}.vendas_app_bronze").count()
produtos_count = spark.table(f"{catalog}.{schema}.produtos_bronze").count()
clientes_loja_count = spark.table(f"{catalog}.{schema}.clientes_loja_bronze").count()
clientes_app_count = spark.table(f"{catalog}.{schema}.clientes_app_bronze").count()

print("=" * 50)
print("RESUMO DA BRONZE")
print("=" * 50)
print(f"Vendas loja: {loja_count} linhas")
print(f"Vendas app:  {app_count} linhas")
print(f"Produtos:    {produtos_count} linhas")
print(f"Clientes loja: {clientes_loja_count} linhas")
print(f"Clientes app:  {clientes_app_count} linhas")
print(f"TOTAL vendas:  {loja_count + app_count} linhas")