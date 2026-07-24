## Resumo

Este projeto foi dividido em duas partes:
- Parte A: responsável por aplicar um pipeline completo de processamento em lote sobre um dataset de E-commerce utilizando a Arquitetura Lambda para tal. Abrange desde uma camada de processamento em lote responsável pela geração de vistas agregadas e mecanismos de gerenciamento, uma camada de velocidade que simula a chegada contínua de novos registros utilizando múltiplas threads e um exemplo de camada de apresentação; 
- Parte B: aplica uma análise exploratória e uma rotina de PCA em uma database de dados do Instituto Nacional de Meteorologia (INMET) do ano 2012.

O projeto foi desenvolvido como Projeto Final da disciplina de Arquitetura de Grande Volume de Dados, integrando conceitos da matéria de Métodos e Análise Multivariada, no 5º semestre do curso de Ciência de Dados e Inteligência Artificial.

## Tecnologias utilizadas
- Python;
- PySpark para tratamento, manipulação dos dados;
- NumPy, Pandas e Matplotlib para visualização;
- Threading para execução de múltiplas tarefas simultâneas.

## Como executar
1. Clone o repositório;
2. Instale as dependências ou abra no Google Colab;
3. Arquitetura Lambda (Camada de Lote/Velocidade): execute célula por célula o Parte A.ipynb.
4. Rotina PCA: execute célula por célula o Parte B.ipynb.

## Funcionalidades
- Análise, tratamento e identificação de inconsistências e valores ausentes;
- Geração de vistas em lote com diferentes métricas agregadas (Média, Contagem, Máximo, Mínimo, Mediana, Moda, Variância e Desvio-padrão) utilizando PySpark;
- Geração automática de logs de processamento;
- Encaminhamento de registros inválidos para arquivos de quarentena;
- Simulação de streaming utilizando múltiplas threads;
- Atualização contínua da vista em tempo real;
- Aplicação de Componentes Principais, teste de variância e matriz W;


## Resultados

### Parte A
A implementação da camada de processamento em lote evidenciou a importância do particionamento dos dados para o processamento eficiente das agregações. Além disso, foram incorporados mecanismos de controle e garantia da qualidade, como o log de processamento e os arquivos de quarentena, permitindo rastrear falhas e identificar registros inconsistentes. A **Figura 1** mostra um exemplo de vista de lote gerado para esse dataframe (apenas para algumas variáveis), onde para cada data obtivemos suas métricas.

<p align="center">
  <img src="imgs/Exemplo de Vista de Lote.png" width="550">
  <br><em>Figura 1 – Exemplo da vista de lote. </em>
</p>

A **Figura 2** mostra um exemplo do arquivo log_processamento, o arquivo evidencia quais arquivos foram processados ou não, e em caso de erro o evidencia.

<p align="center">
  <img src="imgs/Exemplo log_processamento.png" width="550">
  <br><em>Figura 2 – Exemplo de Log de Processamento. </em>
</p>

A implementação da camada de velocidade representou o maior desafio do projeto. A utilização de múltiplas threads para simular o fluxo contínuo de dados exigiu a sincronização entre a geração dos registros e a atualização da vista em tempo real, reproduzindo o comportamento esperado de uma camada de streaming.

### Parte B
A segunda parte do projeto consistiu na aplicação de uma rotina de Análise de Componentes Principais (PCA) sobre uma base de dados meteorológicos disponibilizada pelo Instituto Nacional de Meteorologia (INMET). Inicialmente, os dados passaram por etapas de tratamento e padronização utilizando PySpark, garantindo a consistência necessária para a redução de dimensionalidade.

Conforme apresentado na Figura 3, a análise da variância explicada permitiu determinar a quantidade de componentes principais necessárias para representar a maior parte da variabilidade presente no conjunto de dados, reduzindo a dimensionalidade sem perda significativa de informação.

<p align="center">
  <img src="imgs/Variancia Explicada.png" width="650">
  <br><em>Figura 3 – Variância explicada acumulada pelos componentes principais.</em>
</p>

Após a definição do número de componentes, foi analisada a matriz de pesos (loadings), apresentada na Figura 4, permitindo identificar a contribuição de cada variável original para a formação dos componentes principais e interpretar sua influência na estrutura dos dados.

<p align="center">
  <img src="imgs/Matriz W.png" width="850">
  <br><em>Figura 4 – Matriz de pesos (loadings) dos componentes principais.</em>
</p>

Dessa forma concluímos que:
CP1 --> As variáveis com maior peso são relacionadas a Umidade (-) e Temperatura (+). Os sinais opostos indicam uma relação inversa entre temperatura e umidade. Portanto, essa componente representa principalmente o contraste entre condições quentes e secas e condições mais úmidas.
CP2 --> As variáveis com maior peso foram Pressão Atmosférica da Estação, Pressão Máxima e Pressão Mínima. Como todas apresentam pesos semelhantes e com o mesmo sinal (-), essa componente está associada à variação da pressão atmosférica, representando mudanças nos sistemas de alta e baixa pressão.
CP3 --> As variáveis com maior peso foram Vento x Pressão. Como ambas possuem pesos elevados e sinais opostos, essa componente representa a relação inversa entre vento e pressão.

A Figura 5 apresenta a distribuição tridimensional das amostras utilizando os três primeiros Componentes Principais (CP1, CP2 e CP3). A projeção evidencia como o PCA concentra a maior parte da variabilidade dos dados em poucas dimensões, permitindo uma visualização mais intuitiva da estrutura do conjunto de dados e facilitando a identificação de padrões, agrupamentos naturais e possíveis observações discrepantes.

<p align="center">
  <img src="imgs/Plot 3d com CP.png" width="450">
  <br><em>Figura 5 – Distribuição das amostras projetadas nos três primeiros Componentes Principais.</em>
</p>

## Estrutura do Projeto
```text
📦PF-BigData
 ┣ 📂2012
 ┣ 📂dados_brutos
 ┃ ┣ 📜2017-03-14.csv
 ┃ ┣ 📜2017-03-15.csv
 ┃ ┣ 📜2017-03-16.csv
 ┃ ┣ 📜2017-03-17.csv
 ┃ ┣ 📜2017-03-18.csv
 ┃ ┣ 📜2017-03-19.csv
 ┃ ┣ 📜2017-03-20.csv
 ┃ ┗ 📜2017-03-21.csv
 ┣ 📂dados_novos
 ┃ ┗ 📜fluxo.log
 ┣ 📂gerenciamento
 ┃ ┣ 📜log_processamento.csv
 ┃ ┣ 📜quarentena_linhas_brutas.csv
 ┃ ┗ 📜quarentena_linhas_por_arquivo.csv
 ┣ 📂vistas_lote
 ┃ ┗ 📜vistas_de_lote.csv
 ┣ 📂vistas_tempo_real
 ┃ ┗ 📜contagem_incremental.csv
 ┣ 📜E-commerce Website Logs.csv
 ┣ 📜Parte A.ipynb
 ┗ 📜Parte B.ipynb
```

## Equipe

Projeto desenvolvido em grupo para a disciplina de Arquitetura de Grande Volume de Dados durante o 1º semestre de 2026.

**Integrantes:**
- Edson Eduardo Ferreira - 23908965
- Eduarda Pains Campos - 23882004
- Gabriel Batista Chiezo - 23028678
- Tayana Araujo de Assis - 23880883
- Yan Yoshida Luz - 23911118