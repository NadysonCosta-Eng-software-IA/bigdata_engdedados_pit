# Databricks notebook source
# Caminhos e Catálogo
catalog = "workspace"
schema = "default"

# Ler as tabelas
df_silver = spark.table(f"{catalog}.{schema}.vendas_silver")
df_quarentena = spark.table(f"{catalog}.{schema}.vendas_quarentena")
df_produtos = spark.table(f"{catalog}.{schema}.produtos_bronze")

print(f"✓ Silver: {df_silver.count()} linhas")
print(f"✓ Quarentena: {df_quarentena.count()} linhas")

# COMMAND ----------

from pyspark.sql.functions import col, when

# Contar nulos em campos obrigatórios
nulos = df_silver.select(
    [when(col(c).isNull(), 1).otherwise(0).alias(f"{c}_nulo") for c in ["item_id", "venda_id", "data_hora", "produto_id", "quantidade", "preco_unit"]]
).agg({f"{c}_nulo": "sum" for c in ["item_id", "venda_id", "data_hora", "produto_id", "quantidade", "preco_unit"]})

print("✓ Validação de completude:")
display(nulos)

# COMMAND ----------

from pyspark.sql.functions import countDistinct, count

# Contar item_id únicos vs total
unicidade = df_silver.agg(
    count("item_id").alias("total_linhas"),
    countDistinct("item_id").alias("item_id_unicos")
)

print("✓ Validação de unicidade:")
display(unicidade)

# Se total_linhas == item_id_unicos, não há duplicatas

# COMMAND ----------

# Left join com produtos para encontrar produtos inexistentes
df_consistencia = df_silver.alias("v").join(
    df_produtos.alias("p"),
    col("v.produto_id") == col("p.produto_id"),
    "left"
).select(
    "v.item_id",
    "v.produto_id",
    when(col("p.produto_id").isNull(), "Produto não encontrado").otherwise("OK").alias("status")
)

produtos_inconsistentes = df_consistencia.filter(col("status") == "Produto não encontrado").count()

print(f"✓ Validação de consistência: {produtos_inconsistentes} produtos não encontrados na Silver")

# COMMAND ----------

from pyspark.sql.functions import col

# Contar por motivo de quarentena
defeitos = df_quarentena.groupBy("motivo_quarentena").count().orderBy("count", ascending=False)

print("✓ Defeitos na quarentena por tipo:")
display(defeitos)

# Salvar em variáveis para o relatório
campos_ausentes = df_quarentena.filter(col("motivo_quarentena") == "Campos obrigatórios ausentes").count()
qtd_invalida = df_quarentena.filter(col("motivo_quarentena") == "Quantidade inválida (<= 0)").count()
preco_invalido = df_quarentena.filter(col("motivo_quarentena") == "Preço inválido (<= 0)").count()
produto_fora = df_quarentena.filter(col("motivo_quarentena") == "Produto fora do cadastro").count()

print("\n" + "=" * 50)
print("RESUMO PARA O RELATÓRIO (Seção 7)")
print("=" * 50)
print(f"Quarentena: campos obrigatórios ausentes = {campos_ausentes}")
print(f"Quarentena: quantidade <= 0 = {qtd_invalida}")
print(f"Quarentena: preço <= 0 = {preco_invalido}")
print(f"Quarentena: produto fora do cadastro = {produto_fora}")

# COMMAND ----------

# Criar constraints na tabela silver
# Nota: Constraints só funcionam em tabelas Delta gerenciadas

try:
    # Constraint: quantidade > 0
    spark.sql(f"""
        ALTER TABLE {catalog}.{schema}.vendas_silver 
        ADD CONSTRAINT quantidade_positiva 
        CHECK (quantidade > 0)
    """)
    print("✓ Constraint 'quantidade_positiva' criada")
except Exception as e:
    print(f"⚠ Constraint já existe ou erro: {e}")

try:
    # Constraint: preco_unit > 0
    spark.sql(f"""
        ALTER TABLE {catalog}.{schema}.vendas_silver 
        ADD CONSTRAINT preco_positivo 
        CHECK (preco_unit > 0)
    """)
    print("✓ Constraint 'preco_positivo' criada")
except Exception as e:
    print(f"⚠ Constraint já existe ou erro: {e}")

# COMMAND ----------

print("=" * 50)
print("RESUMO FINAL DA QUALIDADE")
print("=" * 50)
print(f"Silver: {df_silver.count()} linhas válidas")
print(f"Quarentena: {df_quarentena.count()} linhas com defeito")
print(f"  - Campos ausentes: {campos_ausentes}")
print(f"  - Quantidade inválida: {qtd_invalida}")
print(f"  - Preço inválido: {preco_invalido}")
print(f"  - Produto fora do cadastro: {produto_fora}")
print(f"Consistência: {produtos_inconsistentes} produtos não encontrados na Silver")