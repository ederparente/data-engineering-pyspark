# src/pipeline/pipeline.py
import logging
from pyspark.sql import SparkSession
from io_utils.data_handler import DataHandler
from processing.transformations import Transformation
import config.settings as settings

logger = logging.getLogger(__name__)


class Pipeline:
    """
    Encapsula a lógica de execução do pipeline de dados.
    As dependências são injetadas para facilitar os testes e a manutenção.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.dh = DataHandler(self.spark)
        self.transformer = Transformation()

    def run(self):
        """
        Executa o pipeline completo: carga, transformação, e salvamento.
        """
        logger.info("Pipeline iniciado...")

        # 2. Carga de Dados (Input)
        logger.info("Carregando dados de pedidos")
        try:
            pedidos = self.dh.load_pedidos(path=settings.PEDIDOS_PATH)
        except Exception as e:
            logger.error(f"Problemas ao carregar dados de pedidos: {e}")
            return  # Interrompe o pipeline se os pedidos não puderem ser carregados

        logger.info("Carregando dados de pagamentos")
        try:
            pagamentos = self.dh.load_pagamentos(path=settings.PAGAMENTOS_PATH)
        except Exception as e:
            logger.error(f"Problemas ao carregar dados de pagamentos: {e}")
            return  # Interrompe o pipeline se os pedidos não puderem ser carregados

        # 3. Transformações (Processing)
        logger.info("Aplicando transformações...")
        logger.info("Adicionando a coluna valor_total")
        try:
            pedidos = self.transformer.add_valor_total_pedidos(pedidos)
        except Exception as e:
            logger.error(f"Problemas ao adicionar coluna no dataframe: {e}")
            return  # Interrompe o pipeline se a coluna nao for adicionada

        logger.info("Fazendo a junção dos dataframes")
        try:
            pedidos_pagamentos = self.transformer.join_pedidos_clientes(pedidos, pagamentos)
        except Exception as e:
            logger.error(f"Problemas ao relacionar os dataframes: {e}")
            return  # Interrompe o pipeline se a juncao dos dados nao for feita
        
        # 4. Exibição e Salvamento (Output)
        logger.info("Salvando resultado em formato Parquet...")
        self.dh.write_parquet(df=pedidos_pagamentos, path=settings.OUTPUT_PATH)
