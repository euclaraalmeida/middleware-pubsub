"""Três experimentos de desempenho com clientes reais e SQLite isolado."""

import argparse
import ctypes
import logging
import math
import multiprocessing as mp
import os
import platform
import sqlite3
from collections import Counter
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
from types import SimpleNamespace
from uuid import uuid4

from broker.armazenamento import CAPACIDADE_MENSAGENS
from broker.estado import consultar_estado
from broker.servidor import BrokerTCP
from client.publicador import CAPACIDADE_FILA
from exemplos.avaliar_historico import (
    COLUNAS, AssinanteMedido, PublicadorMedido, Registro, consumir, exigir_ok, gravar_csv,
)
from exemplos.sensor_agua import simular
from shared.protocolo import Resultado


def servir(pronto, parar, banco, porta, capacidade):
    with BrokerTCP(porta=porta, banco=banco, capacidade=capacidade) as broker:
        pronto.send(broker.endereco)
        pronto.close()
        parar.wait()


def iniciar_broker(recursos, banco, porta, capacidade):
    contexto = mp.get_context("spawn")
    leitura, escrita = contexto.Pipe(duplex=False)
    parar = contexto.Event()
    processo = contexto.Process(target=servir, args=(escrita, parar, banco, porta, capacidade))
    processo.start()

    def encerrar():
        if processo.is_alive():
            parar.set()
        processo.join(8)
        if processo.is_alive():
            processo.terminate()
            processo.join(3)
        if processo.is_alive():
            processo.kill()
            processo.join(3)
        processo.close()

    recursos.callback(encerrar)
    with leitura, escrita:
        if not leitura.poll(15):
            raise TimeoutError("Broker não iniciou em 15 s")
        host, porta = leitura.recv()
    return processo, SimpleNamespace(host=host, porta=porta)


class SensorMedido(PublicadorMedido):
    def enfileirar(self, topico, temperatura):
        uuid = super().enfileirar(topico, temperatura)
        self.registro.registrar("enfileirada", self.cliente_id, uuid=uuid, fila=self.pendentes)
        return uuid

    def publicar_proxima(self, **opcoes):
        try:
            return super().publicar_proxima(**opcoes)
        except Exception as erro:
            self.registro.registrar("erro_comunicacao", self.cliente_id, detalhe=str(erro))
            raise


class RegistroFilaCheia(logging.Handler):
    def __init__(self, registro):
        super().__init__()
        self.registro = registro

    def emit(self, record):
        if record.msg.startswith("Fila cheia"):
            self.registro.registrar("fila_cheia", record.threadName, fila=CAPACIDADE_FILA)


def trabalhar(recursos, alvo, nome, *args):
    thread = Thread(target=alvo, name=nome, args=args)
    thread.start()
    recursos.callback(thread.join)
    return thread


def aguardar(condicao, timeout, detalhe):
    prazo = monotonic() + timeout
    while not condicao():
        if monotonic() >= prazo:
            raise TimeoutError(detalhe)
        sleep(0.02)


def eventos(registro, tipo, cliente=None):
    with registro._trava:
        return [e for e in registro.eventos
                if e["evento"] == tipo and (cliente is None or e["cliente"] == cliente)]


def aceitas(registro):
    return {e["uuid"] for e in eventos(registro, "ack") if e["resultado"] == "OK"}


def observar(banco, amostras, registro, fase):
    estado = consultar_estado(banco)
    amostras.append(dict(tempo_s=monotonic() - registro.inicio, fase=fase, **estado))
    return estado


def assinante(recursos, endereco, nome, registro, criar=False):
    painel = AssinanteMedido(endereco, nome, registro)
    recursos.callback(painel.fechar)
    painel.conectar()
    if criar:
        exigir_ok(painel.criar_topico("agua/temperatura"))
    exigir_ok(painel.inscrever("agua/temperatura"))
    return painel


def medir_fluxo(args, recursos, banco, processo, endereco, registro, amostras, notas):
    sensores = []
    logger = logging.getLogger("exemplos.sensor_agua")
    monitor = RegistroFilaCheia(registro)
    nivel = logger.level
    logger.addHandler(monitor)
    logger.setLevel(logging.INFO)
    recursos.callback(logger.removeHandler, monitor)
    recursos.callback(logger.setLevel, nivel)

    with ExitStack() as rotinas:
        parar = Event()
        try:
            for i in range(args.assinantes):
                painel = assinante(recursos, endereco, f"painel-{i}", registro, criar=i == 0)
                trabalhar(rotinas, consumir, painel.cliente_id, painel, parar, 0, None, registro)
            for i in range(args.sensores):
                sensor = SensorMedido(endereco, f"sensor-{i}", registro)
                recursos.callback(sensor.fechar)
                sensor.conectar()
                sensores.append(sensor)

            # O relógio da janela começa após preparar todas as conexões e threads.
            liberar = Event()
            def iniciar_sensor(sensor):
                liberar.wait()
                if not parar.is_set():
                    simular(sensor, "agua/temperatura", 1 / args.taxa, parar_sensor[sensor.cliente_id])

            parar_sensor = {sensor.cliente_id: Event() for sensor in sensores}
            geradores = []
            try:
                for sensor in sensores:
                    geradores.append(trabalhar(rotinas, iniciar_sensor, sensor.cliente_id, sensor))
                registro.registrar("inicio", "")
                liberar.set()
                sleep(args.duracao)
                if args.cenario == "queda":
                    registro.registrar("queda", "")
                    processo.terminate()
                    processo.join(8)
                    if processo.is_alive():
                        raise TimeoutError("Não foi possível interromper o broker")
                    inicio_offline = monotonic()
                    sleep(args.queda)
                    registro.registrar("reinicio", "")
                    iniciar_broker(recursos, banco, endereco.porta, args.capacidade)
                    registro.registrar("retorno", "")
                    retorno = eventos(registro, "retorno")[0]["tempo_s"]
                    notas["indisponibilidade_s"] = monotonic() - inicio_offline
                    coorte = {e["uuid"] for e in eventos(registro, "enfileirada")
                              if e["tempo_s"] < retorno}
                    coorte -= {e["uuid"] for e in eventos(registro, "ack")
                               if e["tempo_s"] < retorno and e["resultado"] == "OK"}
                    notas["acumuladas_no_retorno"] = len(coorte)
                    for uuid in coorte:
                        registro.registrar("coorte_retorno", "", uuid=uuid)
                    aguardar(lambda: coorte <= aceitas(registro), args.timeout,
                             "Coorte acumulada ainda sem ACK ao esgotar a janela")
                    registro.registrar("coorte_confirmada", "")
                registro.registrar("fim_janela", "")
                if args.cenario == "assinantes":
                    notas["entregas_confirmadas_amostra"] = contar_confirmacoes(banco, args.assinantes)
                    notas["janela_confirmacoes_s"] = monotonic() - registro.inicio - eventos(
                        registro, "inicio",
                    )[0]["tempo_s"]
            finally:
                for sinal in parar_sensor.values():
                    sinal.set()
                liberar.set()
            for gerador in geradores:
                gerador.join()
            for sensor in sensores:
                registro.registrar("pendencias_saida", sensor.cliente_id, fila=sensor.pendentes)
            observar(banco, amostras, registro, "fim_janela")
            aguardar(lambda: observar(banco, amostras, registro, "drenagem")["entregas_pendentes"] == 0,
                     args.timeout, "Entregas ainda pendentes")
        finally:
            parar.set()


def medir_capacidade(args, recursos, banco, endereco, registro, amostras, notas):
    ativo = assinante(recursos, endereco, "painel-ativo", registro, criar=True)
    offline = assinante(recursos, endereco, "painel-offline", registro)
    offline.fechar()
    sensor = SensorMedido(endereco, "sensor-0", registro)
    recursos.callback(sensor.fechar)
    sensor.conectar()
    parar = Event()
    with ExitStack() as rotinas:
        try:
            trabalhar(rotinas, consumir, ativo.cliente_id, ativo, parar, 0, None, registro)
            registro.registrar("inicio", "")
            sensor.limite_envio = monotonic() + args.timeout
            for _ in range(args.capacidade):
                sensor.enfileirar("agua/temperatura", 24.5)
                if sensor.publicar_proxima(parar=parar) != Resultado.OK:
                    raise RuntimeError("Não foi possível preencher o broker")
            cheio = observar(banco, amostras, registro, "cheio")
            if cheio["mensagens_pendentes"] != args.capacidade:
                raise RuntimeError("Contagem de leituras diferente da capacidade")
            extra = sensor.enfileirar("agua/temperatura", 25.5)
            terminou = Event()
            resultado = []

            def publicar_extra():
                try:
                    resultado.append(sensor.publicar_proxima(parar=parar))
                except Exception as erro:
                    registro.registrar("erro", sensor.cliente_id, detalhe=str(erro))
                finally:
                    terminou.set()

            sensor.limite_envio = monotonic() + args.timeout
            trabalhar(rotinas, publicar_extra, "publicacao-em-espera")
            aguardar(lambda: any(e["uuid"] == extra for e in eventos(registro, "envio")),
                     args.timeout, "Publicação extra não foi enviada")
            if terminou.wait(args.observacao):
                raise RuntimeError("A publicação extra terminou antes de liberar uma vaga")
            observar(banco, amostras, registro, "aguardando_vaga")
            registro.registrar("reconexao", offline.cliente_id)
            offline.conectar()
            trabalhar(rotinas, consumir, offline.cliente_id, offline, parar, 0, None, registro)
            if not terminou.wait(args.timeout) or resultado != [Resultado.OK]:
                raise RuntimeError("A publicação extra não foi aceita após liberar uma vaga")
            aguardar(lambda: observar(banco, amostras, registro, "recuperacao")["entregas_pendentes"] == 0,
                     args.timeout, "Pendências não foram confirmadas")
            registro.registrar("fim_janela", "")
            notas["uuid_extra"] = str(extra)
        finally:
            parar.set()


def memoria_bytes():
    try:
        if os.name == "nt":
            valor = ctypes.c_ulonglong()
            consultar = ctypes.windll.kernel32.GetPhysicallyInstalledSystemMemory
            return valor.value * 1024 if consultar(ctypes.byref(valor)) else None
        memoria = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
        return memoria if memoria > 0 else None
    except (AttributeError, OSError, ValueError):
        return None


def ambiente():
    return dict(
        so=platform.platform(), python=platform.python_version(),
        processador=platform.processor() or os.environ.get("PROCESSOR_IDENTIFIER") or platform.machine(),
        cpus_logicas=os.cpu_count(), memoria_bytes=memoria_bytes(),
    )


def resumir(args, registro, amostras, notas, pasta):
    linhas = sorted(registro.eventos, key=lambda e: e["tempo_s"])
    marcas = {e["evento"]: e["tempo_s"] for e in linhas if e["cliente"] == ""}
    inicio = marcas.get("inicio")
    fim = marcas.get("fim_janela")
    janela = fim - inicio if inicio is not None and fim is not None else None
    envios = {}
    primeiros = {}
    geradas = set()
    confirmadas = {}
    chegadas = {}
    ack_ms, entrega_ms = [], []
    coorte = set()
    pico = Counter()
    for e in linhas:
        tipo, instante, cliente = e["evento"], e["tempo_s"], e["cliente"]
        uuid = e.get("uuid")
        dentro = janela is not None and inicio <= instante <= fim
        if tipo == "enfileirada":
            geradas.add(uuid)
        if "fila" in e:
            pico[cliente] = max(pico[cliente], e["fila"])
        if tipo == "envio":
            envios[cliente, e["solicitacao"]] = instante
            primeiros.setdefault(uuid, instante)
        if tipo == "ack":
            e["latencia_s"] = instante - envios[cliente, e["solicitacao"]]
            if e["resultado"] == "OK":
                confirmadas[uuid] = instante
                if dentro:
                    ack_ms.append(e["latencia_s"] * 1000)
        if tipo == "chegada":
            chegadas[cliente, uuid] = instante
            if uuid in primeiros:
                e["latencia_s"] = instante - primeiros[uuid]
                if dentro:
                    entrega_ms.append(e["latencia_s"] * 1000)
        if tipo == "coorte_retorno":
            coorte.add(uuid)

    if coorte <= confirmadas.keys() and coorte and "retorno" in marcas:
        tempo = max(0, max(confirmadas[u] for u in coorte) - marcas["retorno"])
        notas["recuperacao_coorte_s"] = tempo
        notas["coorte_confirmada_por_s"] = len(coorte) / tempo if tempo else None
    if "uuid_extra" in notas:
        extra = next(e for e in linhas if str(e.get("uuid")) == notas["uuid_extra"] and e["evento"] == "ack")
        notas["espera_extra_s"] = extra["tempo_s"] - primeiros[extra["uuid"]]
        reconexao = next(e["tempo_s"] for e in linhas if e["evento"] == "reconexao")
        drenada = next(a for a in amostras if a["fase"] == "recuperacao" and a["entregas_pendentes"] == 0)
        notas["recuperacao_pendencias_s"] = drenada["tempo_s"] - reconexao

    totais = Counter(e["evento"] for e in linhas)
    na_janela = lambda instante: janela is not None and inicio <= instante <= fim
    aceitas_janela = sum(map(na_janela, confirmadas.values()))
    chegadas_janela = sum(map(na_janela, chegadas.values()))
    final = amostras[-1] if amostras and amostras[-1]["fase"] == "final" else {}
    janela_confirmacoes = notas.get("janela_confirmacoes_s")
    resumo = dict(
        cenario=args.cenario, repeticao=notas.pop("repeticao"), sensores=args.sensores,
        assinantes=args.assinantes, taxa_leituras_s=args.taxa, duracao_config_s=args.duracao,
        queda_config_s=args.queda, capacidade=args.capacidade, timeout_s=args.timeout,
        observacao_s=args.observacao, janela_s=janela, **ambiente(),
        **notas, geradas=len(geradas), aceitas=len(confirmadas), aceitas_janela=aceitas_janela,
        aceitas_por_s=aceitas_janela / janela if janela else None,
        chegadas=len(chegadas), chegadas_janela=chegadas_janela,
        chegadas_por_s=chegadas_janela / janela if janela else None,
        ack_mediana_ms=median(ack_ms) if ack_ms else None,
        ack_p95_ms=sorted(ack_ms)[math.ceil(len(ack_ms) * 0.95) - 1] if ack_ms else None,
        entrega_mediana_ms=median(entrega_ms) if entrega_ms else None,
        entrega_p95_ms=sorted(entrega_ms)[math.ceil(len(entrega_ms) * 0.95) - 1] if entrega_ms else None,
        retransmissoes=totais["envio"] - len(primeiros), erros_comunicacao=totais["erro_comunicacao"],
        erros_execucao=totais["erro"], reentregas=totais["reentrega"],
        duplicatas_na_aplicacao=totais["consumo"] - len({(e["cliente"], e["uuid"]) for e in linhas
                                                        if e["evento"] == "consumo"}),
        fila_cheia=totais["fila_cheia"], pico_fila_sensor=max(pico.values(), default=0),
        geradas_sem_ack=len(geradas - confirmadas.keys()),
        aceitas_sem_chegadas_esperadas=sum(
            (f"painel-{i}", uuid) not in chegadas
            for uuid in confirmadas for i in range(args.assinantes)
        ) if args.cenario != "capacidade" else sum(
            (cliente, uuid) not in chegadas for uuid in confirmadas
            for cliente in ("painel-ativo", "painel-offline")
        ),
        uuids_recebidos_nao_gerados=len({uuid for _, uuid in chegadas} - geradas),
        coorte_com_ack=len(coorte & confirmadas.keys()) if "retorno" in marcas else None,
        coorte_chegadas=sum(uuid in coorte for _, uuid in chegadas) if "retorno" in marcas else None,
        novas_apos_retorno=sum(e["evento"] == "enfileirada" and e["tempo_s"] >= marcas["retorno"]
                              for e in linhas) if "retorno" in marcas else None,
        pendentes_leituras_final=final.get("mensagens_pendentes"),
        pendentes_entregas_final=final.get("entregas_pendentes"),
        entregas_confirmadas_por_s=notas["entregas_confirmadas_amostra"] / janela_confirmacoes
        if janela_confirmacoes else None,
    )
    gravar_csv(pasta / "eventos.csv", COLUNAS, linhas)
    gravar_csv(pasta / "resumo.csv", resumo.keys(), [resumo])
    gravar_csv(pasta / "broker.csv", ("tempo_s", "fase", "mensagens_pendentes",
                                    "entregas_pendentes", "concluidas"), amostras)
    return resumo


def contar_confirmacoes(banco, assinantes):
    uri = banco.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conexao:
        concluidas, parciais = conexao.execute(
            "SELECT (SELECT COUNT(*) FROM identificadores_concluidos WHERE resultado = ?), "
            "(SELECT COUNT(*) FROM entregas WHERE confirmado = 1)", (int(Resultado.OK),),
        ).fetchone()
    return concluidas * assinantes + parciais


def repetir(args, pasta, repeticao):
    pasta.mkdir(parents=True)
    registro = Registro()
    amostras = []
    notas = dict(repeticao=repeticao, iniciado_utc=datetime.now(timezone.utc).isoformat(),
                 versao=args.versao)
    with TemporaryDirectory(prefix="pubsub-avaliacao-") as temporario:
        banco = Path(temporario) / "broker.db"
        try:
            with ExitStack() as recursos:
                processo, endereco = iniciar_broker(recursos, banco, 0, args.capacidade)
                if args.cenario == "capacidade":
                    medir_capacidade(args, recursos, banco, endereco, registro, amostras, notas)
                else:
                    medir_fluxo(args, recursos, banco, processo, endereco, registro, amostras, notas)
        except Exception as erro:
            registro.registrar("erro", "", detalhe=str(erro))
        if banco.exists():
            try:
                observar(banco, amostras, registro, "final")
                notas["entregas_confirmadas_broker"] = contar_confirmacoes(banco, args.assinantes)
            except sqlite3.Error as erro:
                registro.registrar("erro", "", detalhe=str(erro))
    resumo = resumir(args, registro, amostras, notas, pasta)
    print(f"{pasta} | aceitas={resumo['aceitas']} chegadas={resumo['chegadas']} erros={resumo['erros_execucao']}",
          flush=True)
    return resumo["erros_execucao"] == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cenario", choices=("sensores", "assinantes", "capacidade", "queda"))
    parser.add_argument("--sensores", type=int)
    parser.add_argument("--assinantes", type=int)
    parser.add_argument("--taxa", type=float, help="Leituras por segundo por sensor")
    parser.add_argument("--duracao", type=float, help="Janela de carga ou tempo ativo antes da queda")
    parser.add_argument("--queda", type=float, help="Segundos com o broker parado")
    parser.add_argument("--capacidade", type=int, help="Capacidade somente para o ensaio de armazenamento")
    parser.add_argument("--observacao", type=float, default=1, help="Espera com broker cheio antes de reconectar")
    parser.add_argument("--timeout", type=float, default=120, help="Prazo das etapas de recuperação ou preenchimento")
    parser.add_argument("--repeticoes", type=int, default=3)
    parser.add_argument("--saida", type=Path, default=Path("resultados/experimentos"))
    parser.add_argument("--versao", default="", help="Revisão ou identificação da cópia de trabalho")
    args = parser.parse_args()
    args.sensores = args.sensores if args.sensores is not None else (10 if args.cenario == "assinantes" else 1)
    args.assinantes = args.assinantes if args.assinantes is not None else (2 if args.cenario == "capacidade" else 1)
    args.taxa = args.taxa if args.taxa is not None else (10 if args.cenario == "queda" else 1)
    args.duracao = args.duracao if args.duracao is not None else (1 if args.cenario == "queda" else 10)
    args.queda = args.queda if args.queda is not None else (5 if args.cenario == "queda" else None)
    args.capacidade = args.capacidade if args.capacidade is not None else (
        100 if args.cenario == "capacidade" else CAPACIDADE_MENSAGENS
    )
    tempos = [args.taxa, args.duracao, args.observacao, args.timeout]
    if args.queda is not None:
        tempos.append(args.queda)
    if min(args.sensores, args.assinantes, args.repeticoes, args.capacidade) < 1 or any(
        not math.isfinite(x) or x <= 0 for x in tempos
    ):
        parser.error("Use contagens positivas e tempos positivos e finitos")
    if args.cenario == "capacidade" and (args.sensores != 1 or args.assinantes != 2):
        parser.error("O ensaio de capacidade usa um sensor e dois assinantes")
    if args.cenario != "capacidade" and args.capacidade != CAPACIDADE_MENSAGENS:
        parser.error("Use --capacidade somente no ensaio de capacidade")

    pasta = args.saida / args.cenario / uuid4().hex
    resultados = [repetir(args, pasta / f"rep-{i:02}", i) for i in range(1, args.repeticoes + 1)]
    return int(not all(resultados))


if __name__ == "__main__":
    raise SystemExit(main())
