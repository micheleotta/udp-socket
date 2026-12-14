from socket import *
import os
import hashlib
import time

# INICIALIZAÇÃO
# Servidor deve ser executado antes do cliente!

# PORTA
# Operar em porta UDP especificada > 1024
ip = "127.0.0.1"
porta = 12000
DATA_SIZE = 1024
BUFFER_SIZE = 2048
TAM_JANELA = 5  # Selective Repeat
TIMEOUT = 0.5   # temporizadores individuais

# lidar com múltiplos clientes
CLIENTES = {}

# Checksum: uso de hash MD5 para verificar integridade!
def checksum(data):
    return hashlib.md5(data).hexdigest()

# Segmentação: Dividir o arquivo em múltiplos segmentos/pedaços para envio em datagramas UDP.
def separar_arq(arquivo):
    with open(arquivo, "rb") as f:
        while True:
            chunk = f.read(DATA_SIZE)
            if not chunk:
                break
            yield chunk

# Id do cliente
def cliente_id(addr):
    return f"{addr[0]}:{addr[1]}"

# criar cliente
def criar_cliente(addr, arquivo):
    # segmentação do arquivo
    segmentos = list(separar_arq(arquivo))

    CLIENTES[cliente_id(addr)] = {
        "addr": addr,
        "arquivo": arquivo,
        "segmentos": segmentos,  # arquivo segmentado
        "total": len(segmentos), # numero total de segmentos
        "base": 0,           # base da janela
        "next_seq": 0,       # segmento atual
        "acked": set(),      # armazenar quais segmentos receberam ACK
        "buffer": {},        # buffer / janela de envio
        "temporizadores": {} # controle de temporizadores individuais
    }

    # retorna quantidade total de segmentos
    return len(segmentos)

# Enviar segmentos dentro da janela -> Selective Repeat
def enviar_janela(cliente):
    while (cliente["base"] <= cliente["next_seq"] and cliente["next_seq"] < cliente["base"] + TAM_JANELA and cliente["next_seq"] < cliente["total"]):

        seq = cliente["next_seq"]
        chunk = cliente["segmentos"][seq]
        chk = checksum(chunk)

        # cabeçalho customizado -> seq | checksum | chunk (conteúdo)
        header = f"{seq}|{chk}|".encode()
        pacote = header + chunk

        serverSocket.sendto(pacote, cliente["addr"])

        cliente["buffer"][seq] = pacote # janela
        cliente["temporizadores"][seq] = time.time() # seta o temporizador individual

        print(f"[{cliente_id(cliente['addr'])}] Enviado {seq}")
        cliente["next_seq"] += 1

# Receber ACKs
def processar_ack(client, seq):
    if seq not in client["acked"]:
        client["acked"].add(seq)
        print(f"[{cliente_id(client['addr'])}] ACK: {seq}")

    # desliza a janela se possível
    while client["base"] in client["acked"]:
        client["buffer"].pop(client["base"], None)
        client["base"] += 1

# RETRANSMISSÃO seletiva
# Reenvio de segmentos específicos (devido a perdas ou erros)
def verificar_timeouts():
    tempo_atual = time.time()

    for client in CLIENTES.values():
        for seq in range(client["base"], client["next_seq"]):
            if seq not in client["acked"]:
                if tempo_atual - client["temporizadores"][seq] > TIMEOUT:
                    # TIMEOUT
                    print(f"[{cliente_id(client['addr'])}] TIMEOUT: reenviando {seq}")
                    serverSocket.sendto(client["buffer"][seq], client["addr"]) # reenvio individual
                    client["temporizadores"][seq] = tempo_atual # reinicia o timer do pacote!

# Cria o socket UDP (IPv4, Datagrama)
serverSocket = socket(AF_INET, SOCK_DGRAM)
serverSocket.bind((ip, porta))
serverSocket.settimeout(0.1)
print(f"Servidor @{ip}:{porta} aguardando requisição...")

while True:
    # RECEPÇÃO E PROTOCOLO
    # Aguardar conexões/mensagens de clientes
    try:
        msg, addr = serverSocket.recvfrom(BUFFER_SIZE)
        cid = cliente_id(addr)
        req = msg.decode().strip()
        
        # Verificar tipo requisição
        # Requisição de arquivo
        if req.startswith("GET /"):
            caminho = req.split(" ", 1)[1].lstrip("/")
            arquivo = "arquivos/" + caminho

            # PROCESSAMENTO DE REQUISIÇÃO
            # Verificar se o arquivo solicitado existe
            # Se não existir: enviar mensagem de erro
            if not os.path.exists(arquivo):
                serverSocket.sendto(b"ERRO_ARQ", addr)
                continue
            
            # TRANSMISSÃO DO ARQUIVO (se existe)
            print(f"[{cid}] Enviando arquivo: {caminho}\n")
            total = criar_cliente(addr, arquivo)
            # Envia o número total de segmentos
            serverSocket.sendto(str(total).encode(), addr)

        # ACK
        elif req.startswith("ACK"):
            if cid in CLIENTES:
                seq = int(req.split("|")[1])
                processar_ack(CLIENTES[cid], seq)
    
    except timeout:
        pass
    
    # Envio + verificar timeout de todos os clientes
    for client in list(CLIENTES.values()):
        enviar_janela(client)

        # se arquivo inteiro já foi enviado -> encerra sessão
        if client["base"] >= client["total"]:
            print(f"[{cliente_id(client['addr'])}] Arquivo enviado!\n")
            CLIENTES.pop(cliente_id(client["addr"]))

    verificar_timeouts()