# src/processing/transformations.py
import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


class Transformation:
    """
    Classe que contém as transformações e regras de negócio da aplicação.
    """

    def add_valor_total_pedidos(self, pedidos: DataFrame) -> DataFrame:
        """Adiciona a coluna 'valor_total' (valor_unitario * quantidade) ao DataFrame de pedidos."""
        logger.info("Adicionando a coluna valor_total")
        return pedidos.withColumn(
            "valor_total", F.col("valor_unitario") * F.col("quantidade")
        )

    def join_pedidos_clientes(
        self, pedidos: DataFrame, pagamentos: DataFrame
    ) -> DataFrame:
        """Faz a junção entre os DataFrames de pedidos e clientes."""
        logger.info("Fazendo a junção dos dataframes")
        return (
            pedidos.join(pagamentos, pagamentos.id_pedido == pedidos.id_pedido, "inner")
            .filter(F.col("avaliacao_fraude.fraude") == False)
            .filter(F.col("status") == False)
            .filter(F.year("data_criacao") == 2025)
            .select(
                pedidos.id_pedido,
                pedidos.uf,
                pagamentos.forma_pagamento,
                pagamentos.valor_pagamento,
                pedidos.valor_total,
                pedidos.data_criacao,
            )
            .orderBy(pedidos.uf, pagamentos.forma_pagamento, pedidos.data_criacao)
        )
