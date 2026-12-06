# Databricks notebook source
# ============================================================
# CÉLULA 1: LEITURA DA BRONZE (100% Compatível com Community Edition)
# ============================================================

catalog = "workspace"
schema = "default"

# 🚨 Leitura direta via DataFrame API. 
# Isso SEMPRE lê a versão mais recente do Delta Lake, sem precisar de REFRESH ou CLEAR CACHE.
df_loja = spark.read.format("delta").table(f"{catalog}.{schema}.vendas_loja_bronze")
df_app = spark.read.format("delta").table(f"{catalog}.{schema}.vendas_app_bronze")
df_produtos = spark.read.format("delta").table(f"{catalog}.{schema}.produtos_bronze")

# Forçar a contagem para garantir que os dados foram materializados do disco
loja_count = df_loja.count()
app_count = df_app.count()
produtos_count = df_produtos.count()

print("✓ Bronze lida com sucesso!")
print(f"  - Loja:     {loja_count} linhas")
print(f"  - App:      {app_count} linhas")
print(f"  - Produtos: {produtos_count} linhas")
print(f"  - TOTAL:    {loja_count + app_count} linhas de vendas")

# COMMAND ----------

# ============================================================
# CÉLULA 2: PADRONIZAÇÃO DAS VENDAS DA LOJA (CORRIGIDA)
# ============================================================
from pyspark.sql.functions import col, regexp_replace, lit, when

# Verifica se a coluna cupom já existe na tabela da loja
loja_cols = df_loja.columns
cupom_col = col("cupom") if "cupom" in loja_cols else lit(None).cast("string").alias("cupom")

df_loja_padrao = df_loja.select(
    col("item_id").cast("string"),
    col("venda_id").cast("string"),
    col("data_hora").cast("timestamp").alias("data_hora"),
    col("produto_id").cast("string"),
    col("quantidade").cast("int"),
    # 🚨 FORÇAR CONVERSÃO PARA DOUBLE (remove vírgulas, converte para número)
    regexp_replace(col("preco_unit").cast("string"), ",", ".").cast("double").alias("preco_unit"),
    regexp_replace(col("cpf_cliente").cast("string"), "[^0-9]", "").alias("cpf_cliente"),
    lit("loja").alias("canal"),
    cupom_col,
    col("arquivo_origem"),
    col("dt_ingestao")
)

# 🔍 DEBUG: Verificar se a conversão funcionou
print("✓ Vendas da loja padronizadas")
print(f"  Schema da coluna preco_unit: {df_loja_padrao.schema['preco_unit'].dataType}")
print(f"  Primeiras 3 linhas:")
df_loja_padrao.select("item_id", "quantidade", "preco_unit").show(3)

# COMMAND ----------

from pyspark.sql.functions import to_timestamp

df_app_padrao = df_app.select(
    col("cod_item").alias("item_id"),
    col("pedido").alias("venda_id"),
    to_timestamp(col("dt_pedido"), "dd/MM/yyyy HH:mm").alias("data_hora"),
    col("sku").alias("produto_id"),
    col("qtd").cast("int").alias("quantidade"),
    regexp_replace(col("valor_unit").cast("string"), ",", ".").cast("double").alias("preco_unit"), # Troca vírgula por ponto
    regexp_replace(col("cpf").cast("string"), "[^0-9]", "").alias("cpf_cliente"), # Remove pontos e traços
    lit("app").alias("canal"),
    lit(None).cast("string").alias("cupom"), # App não tem cupom
    col("arquivo_origem"),
    col("dt_ingestao")
)

print("✓ Vendas do app padronizadas")

# COMMAND ----------

# Unir as duas fontes
df_vendas_union = df_loja_padrao.unionByName(df_app_padrao)

# Left Join com produtos para validar
df_com_produtos = df_vendas_union.alias("v").join(
    df_produtos.alias("p"),
    col("v.produto_id") == col("p.produto_id"),
    "left"
).select(
    "v.*",
    when(col("p.produto_id").isNull(), "Produto fora do cadastro").otherwise(None).alias("erro_produto")
)

print(f"✓ União realizada. Total de linhas cruas: {df_com_produtos.count()}")

# COMMAND ----------

# Aplicar regras de defeito
df_validado = df_com_produtos.withColumn("motivo_quarentena",
    when(col("item_id").isNull() | col("produto_id").isNull() | col("quantidade").isNull() | col("preco_unit").isNull(), "Campos obrigatórios ausentes")
    .when(col("quantidade") <= 0, "Quantidade inválida (<= 0)")
    .when(col("preco_unit") <= 0, "Preço inválido (<= 0)")
    .when(col("erro_produto").isNotNull(), "Produto fora do cadastro")
    .otherwise(None)
)

# Separar em dois DataFrames
df_silver = df_validado.filter(col("motivo_quarentena").isNull()).drop("motivo_quarentena", "erro_produto")
df_quarentena = df_validado.filter(col("motivo_quarentena").isNotNull())

print(f"✓ Linhas válidas (Silver): {df_silver.count()}")
print(f"✓ Linhas com defeito (Quarentena): {df_quarentena.count()}")

# COMMAND ----------

from delta.tables import DeltaTable

# 1. Criar a tabela silver vazia se for a primeira vez
if not spark.catalog.tableExists(f"{catalog}.{schema}.vendas_silver"):
    df_silver.limit(0).write.format("delta").saveAsTable(f"{catalog}.{schema}.vendas_silver")

silver_table = DeltaTable.forName(spark, f"{catalog}.{schema}.vendas_silver")

# 🚨 2. DEDUPLICAR O SOURCE ANTES DO MERGE
df_silver_dedup = df_silver.dropDuplicates(["item_id"])

print(f"🔍 Source original: {df_silver.count()} linhas | Source deduplicado: {df_silver_dedup.count()} linhas")

# 3. MERGE (UPSERT) com evolução de esquema nativa do Serverless
silver_table.alias("target").merge(
    df_silver_dedup.alias("source"),
    "target.item_id = source.item_id"
).withSchemaEvolution() \
 .whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()

print("✓ MERGE na Silver concluído com sucesso!")


# COMMAND ----------

# 1. Criar a tabela de quarentena vazia se for a primeira vez
if not spark.catalog.tableExists(f"{catalog}.{schema}.vendas_quarentena"):
    df_quarentena.limit(0).write.format("delta").saveAsTable(f"{catalog}.{schema}.vendas_quarentena")

quarentena_table = DeltaTable.forName(spark, f"{catalog}.{schema}.vendas_quarentena")

# 🚨 2. DEDUPLICAR O SOURCE ANTES DO MERGE
df_quarentena_dedup = df_quarentena.dropDuplicates(["item_id"])

# 3. MERGE (UPSERT)
quarentena_table.alias("target").merge(
    df_quarentena_dedup.alias("source"),
    "target.item_id = source.item_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()

print("✓ MERGE na Quarentena concluído com sucesso!")

# COMMAND ----------

silver_count = spark.table(f"{catalog}.{schema}.vendas_silver").count()
quarentena_count = spark.table(f"{catalog}.{schema}.vendas_quarentena").count()

print("=" * 50)
print("RESUMO PÓS-SILVER")
print("=" * 50)
print(f"Total acumulado na Silver:     {silver_count} linhas")
print(f"Total acumulado na Quarentena: {quarentena_count} linhas")