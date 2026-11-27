import tempfile
import unittest
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep
from unittest.mock import Mock, patch

from broker.servidor import BrokerTCP
from client.assinante import Assinante
from client.publicador import Publicador
from exemplos.sensor_agua import simular
from shared.protocolo import Operacao, Resultado, codificar, decodificar


class TestSensorAgua(unittest.TestCase):
    def aguardar(self, condicao, prazo=5):
        limite = monotonic() + prazo
        while not condicao():
            self.assertLess(monotonic(), limite, "O estado esperado não foi atingido")
            sleep(0.01)

    def iniciar_sensor(self, publicador):
        parar = Event()
        sensor = Thread(target=simular, args=(publicador, "agua", 0.01, parar), daemon=True)
        sensor.start()

        def encerrar():
            parar.set()
            sensor.join(timeout=8)
            self.assertFalse(sensor.is_alive())

        self.addCleanup(encerrar)
        return parar, encerrar

    def test_ack_pendente_nao_impede_enfileirar_e_fila_cheia_aguarda_vaga(self):
        cliente = Publicador()
        conexao = Mock()
        liberar_primeiro_ack = Event()
        liberar_segunda_espera = Event()
        segunda_espera = Event()
        original = cliente.enfileirar
        cliente.enfileirar = Mock(wraps=original)
        gerar = self.enterContext(patch("exemplos.sensor_agua.random.uniform", return_value=25))
        self.enterContext(patch("exemplos.sensor_agua.CAPACIDADE_FILA", 3))
        self.enterContext(patch("client.publicador.CAPACIDADE_FILA", 3))
        self.enterContext(patch("client.conexao.socket.create_connection", return_value=conexao))

        def receber(_):
            quadro = decodificar(conexao.sendall.call_args.args[0])
            if conexao.recv.call_count == 1:
                if not liberar_primeiro_ack.wait(5):
                    raise TimeoutError
                return codificar(
                    Operacao.ACK_PUBLICACAO, quadro.id_solicitacao,
                    uuid=quadro.campos["uuid"], resultado=Resultado.OK,
                )
            segunda_espera.set()
            liberar_segunda_espera.wait(5)
            raise TimeoutError

        conexao.recv.side_effect = receber
        parar, encerrar = self.iniciar_sensor(cliente)
        try:
            self.aguardar(lambda: cliente.pendentes == 3 and conexao.recv.call_count == 1)
            sleep(0.05)
            self.assertEqual(gerar.call_count, 3)
            self.assertEqual(cliente.enfileirar.call_count, 3)
            liberar_primeiro_ack.set()
            self.assertTrue(segunda_espera.wait(5))
            self.aguardar(lambda: cliente.enfileirar.call_count == 4 and cliente.pendentes == 3)
            parar.set()
            liberar_segunda_espera.set()
            encerrar()
            self.assertEqual(cliente.pendentes, 3)
            self.assertEqual(conexao.sendall.call_count, 2)
            conexao.close.assert_called_once()
        finally:
            liberar_primeiro_ack.set()
            liberar_segunda_espera.set()

    def test_broker_desligado_acumula_e_reenvia_em_fifo_com_uuid_original(self):
        pasta = self.enterContext(tempfile.TemporaryDirectory())
        banco = Path(pasta) / "broker.db"
        inicial = BrokerTCP(porta=0, banco=banco)
        endereco = inicial.endereco
        with inicial:
            inicial.armazenamento.criar_topico("agua")
            inicial.armazenamento.registrar_cliente("painel")
            inicial.armazenamento.inscrever("painel", "agua")

        cliente = Publicador(*endereco, cliente_id="sensor")
        identificadores = []
        original = cliente.enfileirar

        def registrar(topico, temperatura):
            uuid = original(topico, temperatura)
            identificadores.append(uuid)
            return uuid

        cliente.enfileirar = registrar
        self.enterContext(patch("exemplos.sensor_agua.INTERVALO_RECONEXAO", 0.1))
        with self.assertLogs("exemplos.sensor_agua", "WARNING") as logs:
            _, encerrar = self.iniciar_sensor(cliente)
            self.aguardar(lambda: cliente.pendentes >= 5 and logs.output)
            self.assertIn("Falha de comunicação", logs.output[0])
            fila_original = identificadores[:5]
            with BrokerTCP(*endereco, banco=banco):
                painel = Assinante(*endereco, cliente_id="painel")
                try:
                    painel.conectar()
                    recebidas = [painel.receber(timeout=5).campos["uuid"] for _ in fila_original]
                    self.assertEqual(recebidas, fila_original)
                    encerrar()
                finally:
                    painel.fechar()
