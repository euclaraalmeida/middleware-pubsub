"""Cliente TCP síncrono para publicar leituras na ordem da fila."""

import logging
from collections import deque
from dataclasses import dataclass
from threading import Lock
from uuid import UUID, uuid4

from shared.protocolo import (
    ErroProtocolo,
    Operacao,
    Resultado,
    codificar,
)


from .conexao import TEMPO_ACK, ConexaoTCP
from .conexao import IdentificacaoRecusada as IdentificacaoRecusada


CAPACIDADE_FILA = 1000
LOG = logging.getLogger(__name__)


class FilaCheia(Exception):
    """A nova leitura não entrou na fila."""


@dataclass(frozen=True)
class Leitura:
    uuid: UUID
    topico: str
    temperatura: float

    def codificar_publicacao(self, id_solicitacao):
        return codificar(
            Operacao.PUBLICAR, id_solicitacao,
            uuid=self.uuid, topico=self.topico, temperatura=self.temperatura,
        )


class Publicador(ConexaoTCP):
    """Permite enfileirar em outra thread, com um único responsável pelo envio."""

    def __init__(self, host="127.0.0.1", porta=5000, *, cliente_id=None):
        super().__init__(host, porta, cliente_id=cliente_id)
        self._fila = deque()
        self._trava_fila = Lock()

    @property
    def pendentes(self):
        with self._trava_fila:
            return len(self._fila)

    def enfileirar(self, topico, temperatura):
        """Valida e insere a leitura, retornando seu UUID."""
        with self._trava_fila:
            if len(self._fila) >= CAPACIDADE_FILA:
                raise FilaCheia(f"A fila já contém {CAPACIDADE_FILA} leituras")
            leitura = Leitura(uuid4(), topico, temperatura)
            # Valida os campos com o protocolo antes de ocupar um lugar na fila.
            leitura.codificar_publicacao(1)
            self._fila.append(leitura)
        return leitura.uuid

    def fechar(self):
        """Fecha o transporte e mantém as leituras em RAM."""
        self._fechar_conexao()

    def publicar_proxima(self, *, parar=None):
        """Retorna o resultado do ACK ou None se a fila estiver vazia ou o envio parar.

        Repete em caso de timeout do ACK. Erros de conexão são propagados e
        uma nova chamada pode reconectar e tentar a mesma leitura.
        Um evento opcional permite interromper entre tentativas, preservando a fila.
        """
        with self._trava_fila:
            if not self._fila:
                return None
            leitura = self._fila[0]
        if parar is not None and parar.is_set():
            return None
        try:
            self.conectar()
            while True:
                if parar is not None and parar.is_set():
                    return None
                identificador = self._proximo_id()
                self._enviar(leitura.codificar_publicacao(identificador))
                LOG.info("%s aguardando ACK de publicação", leitura.uuid)
                try:
                    ack = self._aguardar(identificador, Operacao.ACK_PUBLICACAO)
                except TimeoutError:
                    LOG.info("%s sem ACK em %s s, retransmitindo", leitura.uuid, TEMPO_ACK)
                    continue
                if ack.campos["uuid"] != leitura.uuid:
                    raise ErroProtocolo("UUID do ACK difere do UUID publicado")
                break
        except (OSError, ErroProtocolo):
            self.fechar()
            raise

        resultado = ack.campos["resultado"]
        if resultado in (Resultado.OK, Resultado.DESCARTADA_SEM_INSCRITOS):
            with self._trava_fila:
                self._fila.popleft()
            LOG.info("%s resultado definitivo: %s", leitura.uuid, resultado.name)
        else:
            LOG.warning("%s recusada (%s), mantida na fila", leitura.uuid, resultado.name)
        return resultado
