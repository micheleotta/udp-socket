from socket import *
import hashlib
import time

# INICIALIZAÇÃO
# O cliente deve ser executado após o servidor estar ativo.

BUFFER_SIZE = 2048
TAM_JANELA = 5 # Selective Repeat
TIMEOUT_GLOBAL = 10

# Uso de hash MD5 para verificar integridade!
def checksum(data):
    return hashlib.md5(data).hexdigest()

# Enviar ACK individual
def enviar_ack(sock, server, seq):
    ack_msg = f"ACK|{seq}".encode()
    sock.sendto(ack_msg, server)

def processar_segmento(seq, recv_checksum, chunk, recebidos, buffer, perdas, rcv_base, sock, server):
    # SIMULAÇÃO DE PERDAS
    if seq in perdas:
        print(f"PERDA: segmento {seq}")
        perdas.remove(seq) # perder apenas uma vez, receber a retransmissão!
        return rcv_base

    # Verificar integridade do pacote
    if checksum(chunk) != recv_checksum:
        # Se cálculo não bate -> erro de bits!
        print(f"CORROMPIDO: segmento {seq}")
        return rcv_base

    # Se o segmento está dentro da janela!
    if rcv_base <= seq and seq < rcv_base + TAM_JANELA:
        print(f"RECEBIDO: segmento {seq}")
        # Recepção em ordem
        if seq == rcv_base:
            recebidos[seq] = chunk
            rcv_base += 1

            # Deslizar a janela se possível!
            while rcv_base in buffer:
                recebidos[rcv_base] = buffer[rcv_base]
                del buffer[rcv_base]
                rcv_base += 1
        else: # Armazenar se fora de ordem
            if seq not in buffer: # evitar duplicata
                buffer[seq] = chunk
        # Enviar ACK individual -> Selective Repeat
        enviar_ack(sock, server, seq)
    # Pacote antigo -> essencial para o remetente avançar
    elif rcv_base - TAM_JANELA <= seq and seq < rcv_base:
        print(f"RECEBIDO (antigo): segmento {seq} -> reenviando ACK")
        enviar_ack(sock, server, seq)

    return rcv_base

# Receber todos os segmentos do arquivo
def receber_segmentos(sock, server, total, perdas):
    recebidos = {}
    buffer = {}
    rcv_base = 0
    inicio = time.time()
    while len(recebidos) < total:
        try:
            pacote, _ = sock.recvfrom(BUFFER_SIZE)
        except timeout:
            print("Timeout no cliente... aguardando retransmissão")
            if time.time() - inicio > TIMEOUT_GLOBAL:
                print("\nERRO: Conexão perdida")
                sock.close()
                exit()
            continue

        # recebe no formato -> seq | checksum | chunk (conteúdo)
        partes = pacote.split(b"|", 2)
        seq = int(partes[0])
        recv_checksum = partes[1].decode()
        chunk = partes[2]
        
        rcv_base = processar_segmento(seq, recv_checksum, chunk, recebidos, buffer, perdas, rcv_base, sock, server)
    
    return recebidos

# MONTAGEM
def montar_arquivo(arquivo, recebidos, total):
    nome, ext = arquivo.split(".")
    novo = f"recebidos/{nome}_recebido.{ext}"
    with open(novo, "wb") as f:
        for i in range(total):
            f.write(recebidos[i])
    print(f"\nArquivo recebido com sucesso! -> {novo}") # informar sucesso

# CONEXÃO
# Usuário especifica endereço IP e porta do servidor UDP ao qual deseja se conectar
# entrada -> @IP_Servidor:Porta_Servidor/nome_do_arquivo.ext
entrada = input("Digite @IP_Servidor:PORTA_Servidor/nome_do_arquivo.ext: ")
try:
    endereco, arquivo = entrada.split("/")
    ip_porta = endereco.replace("@", "")
    ip, porta = ip_porta.split(":")
    porta = int(porta)
except:
    print("Entrada inválida, deve seguir: @IP_Servidor:PORTA_Servidor/nome_do_arquivo.ext")
    exit()
    
# Simulação de perda
perdas_input = input("Insira quais segmentos deseja perder (exemplo: 2,5,8 ou ENTER para nenhum): ")
if perdas_input.strip() == "":
    perdas = set()
else:
    perdas = set(map(int, perdas_input.split(",")))
print(f"Segmentos que serão descartados: {sorted(perdas)}")

# Cria o socket UDP (IPv4, Datagrama)
clientSocket = socket(AF_INET, SOCK_DGRAM) # AF_INET (Address Family - Internet)  SOCK_DGRAM (Socket Datagram)
clientSocket.settimeout(2)

# REQUISIÇÃO
# Enviar uma requisição ao servidor, solicitar arquivo específico -> GET /nome_arquivo
requisicao = f'GET /{arquivo}'
# define IP e Porta do destino em uma tupla
server = (ip, porta)
clientSocket.sendto(requisicao.encode(), server)

# RECEPÇÃO
try:
    data, _ = clientSocket.recvfrom(BUFFER_SIZE)
except: # se inicializado antes do servidor
    print("\nERRO: Não foi possível conectar ao servidor")
    clientSocket.close()
    exit()
# Erro de arquivo inexistente
if data == b"ERRO_ARQ":
    print("\nERRO: Arquivo não encontrado")
    clientSocket.close()
    exit()

# Recebe a quantidade total de segmentos do arquivo, se existir
total_segmentos = int(data.decode())
print(f"\nAguardando {total_segmentos} segmentos:")

recebidos = receber_segmentos(clientSocket, server, total_segmentos, perdas)

# Se arquivo OK (todos segmentos recebidos) -> reconstroi
montar_arquivo(arquivo, recebidos, total_segmentos)

# Encerra a conexão
clientSocket.close()