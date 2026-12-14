# udp-socket

Transferência de arquivos confiável sobre UDP com Sockets!

Aplicação cliente-servidor para transferência de arquivos utilizando o protocolo UDP, com implementação de mecanismos básicos de controle e confiabilidade, simulando funcionalidades oferecidas nativamente pelo TCP

### Fluxo
1. Inicialização do **servidor**
2. Inicialização do **cliente**
3. **Cliente** envia uma requisição de arquivo ao **servidor**
4. **Servidor** verifica se o arquivo existe (em `/arquivos`) → se sim, envia primeiro o número total de segmentos e, em seguida, os segmentos do arquivo especificado em datagramas UDP
5. **Cliente** aguarda o recebimento de todos os segmentos, realizando a verificação de integridade
6. **Cliente** salva e monta o arquivo localmente (`/recebidos`)

## Servidor (`servidor.py`)
* **Inicialização:** deve ser executado **antes** do cliente
* **Porta** = `12000`
* **Recepção e Protocolo:**
    - Aguarda conexões/mensagens de clientes
    - Interpreta as requisições recebidas → cliente requisita arquivos por `GET /nome_do_arquivo.ext`
* **Processamento da Requisição:**
    - Verifica se o arquivo solicitado existe (`/arquivos`)
    - Se não existir → envia uma mensagem de erro ao cliente
* **Transmissão do Arquivo (se existir):**
    - **Segmentação:** divide o arquivo em múltiplos segmentos/pedaços para envio em datagramas UDP, por controle de janela com Selective Repeat
    - **Cabeçalho customizado:** `seq | checksum | chunk (conteúdo)`
    - **Retransmissão seletiva:** reenvio de segmentos específicos caso o cliente solicite (devido a perdas ou erros)

## Servidor (`cliente.py`)
* **Inicialização:** deve ser executado **após** o servidor estar ativo
* **Conexão:** usuário especifica o endereço IP e a porta do servidor UDP ao qual deseja se conectar
* **Requisição:** cliente envia uma requisição de arquivo ao servidor `@IP_Servidor:Porta_Servidor/nome_do_arquivo.ext`
* **Simulação de Perda:** via input do usuário
* **Recepção e Montagem:**
    - Recebe os segmentos do arquivo enviados pelo servidor
    - Armazena e ordena os segmentos recebidos
    - Verifica a integridade de cada segmento → com checksum por hash MD5
* **Verificação e Finalização:**
    - Após o recebimento de todos os segmentos esperados, verifica a integridade e completude do arquivo
    - **Caso o arquivo estiver OK** → salva o arquivo reconstruído localmente (`/recebidos`) e informa sucesso ao usuário
    - **Caso o arquivo estiver com erro ou incompleto** →
        1. identifica quais segmentos estão faltando ou corrompidos;
        2. solicita a retransmissão desses segmentos específicos ao servidor;
        3. repete o processo de recepção e verificação até que o arquivo esteja completo e correto
* **Interpretação de Erros:** interpreta e exibe mensagens de erro recebidas do servidor

## Como rodar:
* `python servidor.py`
* `python cliente.py`
