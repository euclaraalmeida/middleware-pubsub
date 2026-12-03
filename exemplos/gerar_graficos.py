"""Gera figuras PNG e SVG a partir do consolidado de uma campanha."""

import argparse
import csv
import math
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, NullLocator


AZUL = "#2158A5"
VERDE = "#087D70"
ROXO = "#7045A1"
ALERTA = "#B34E14"
TEXTO = "#182F45"
MUTED = "#475C71"


def ler_csv(arquivo):
    with arquivo.open(encoding="utf-8-sig", newline="") as entrada:
        return list(csv.DictReader(entrada))


def agrupar(linhas, prefixo, configuracoes, medidas):
    grupos = []
    for configuracao in configuracoes:
        chave = f"{prefixo}-{configuracao}"
        grupo = sorted(
            (r for r in linhas if r["configuracao"] == chave),
            key=lambda r: int(r["repeticao"]),
        )
        if [r["repeticao"] for r in grupo] != ["1", "2", "3"]:
            raise ValueError(f"{chave}: são necessárias as três repetições originais")
        for linha in grupo:
            for medida in medidas:
                dado = linha.get(medida)
                if not dado or not math.isfinite(float(dado)):
                    raise ValueError(f"{chave}, repetição {linha['repeticao']}: falta {medida}")
        grupos.append(grupo)
    return grupos


def numero_pt(valor, _):
    return f"{valor:,.6g}".replace(",", "_").replace(".", ",").replace("_", ".")


def grafico(destino, nome, titulo, subtitulo, eixo_x, rotulos, eixo_y,
            grupos, series, nota, *, log=False, destacar=False):
    fig, ax = plt.subplots(figsize=(9.6, 5.5), facecolor="white")
    fig.subplots_adjust(left=0.13, right=0.96, top=0.74, bottom=0.26)
    fig.text(0.13, 0.943, titulo, size=23, weight="bold", color=TEXTO, va="top")
    fig.text(0.13, 0.856, subtitulo, size=11, color=MUTED, va="top")
    fig.text(0.13, 0.035, nota, size=9, color=MUTED, va="bottom", linespacing=1.5)
    ax.set_axisbelow(True)
    ax.grid(axis="y", color="#DCE4ED")
    for lado in ("top", "right", "left"):
        ax.spines[lado].set_visible(False)
    ax.spines["bottom"].set_color("#BBC9D8")
    ax.tick_params(length=0, colors=MUTED, pad=8)
    ax.set_xlabel(eixo_x, color=TEXTO, labelpad=10)
    ax.set_ylabel(eixo_y, color=TEXTO, labelpad=11)
    x = range(len(rotulos))
    ax.set_xticks(x, rotulos)
    ax.set_xlim(-0.37, len(rotulos) - 0.63)
    if log:
        ax.set_yscale("log")
        ax.set_yticks([5, 10, 50, 100, 500, 1000, 5000])
        ax.yaxis.set_minor_locator(NullLocator())
        ax.set_ylim(4, 6500)
    ax.yaxis.set_major_formatter(FuncFormatter(numero_pt))

    legenda = []
    alerta = None
    for campo, rotulo, cor in series:
        valores = [[float(r[campo]) for r in grupo] for grupo in grupos]
        linha, = ax.plot(x, [median(v) for v in valores], color=cor,
                         marker="o", markersize=7, linewidth=2.3, label=rotulo)
        legenda.append(linha)
        for i, (grupo, observacoes) in enumerate(zip(grupos, valores)):
            for registro, y, deslocamento in zip(grupo, observacoes, (-0.15, -0.075, 0.12)):
                if destacar and int(registro["erros_execucao"]):
                    alerta = i + deslocamento, y, registro
                    ax.scatter(alerta[0], y, marker="D", s=72, color=ALERTA,
                               edgecolor="white", zorder=6)
                else:
                    ax.scatter(i + deslocamento, y, s=33, facecolors="white",
                               edgecolors=cor, alpha=0.8, zorder=4)
    legenda.append(Line2D([], [], marker="o", markerfacecolor="white",
                          markeredgecolor=MUTED, linestyle="none", label="Repetição individual"))
    if not log:
        ax.set_ylim(bottom=0)
    if alerta:
        px, py, registro = alerta
        pendentes = int(registro["pendentes_entregas_final"])
        ax.annotate(
            f"Repetição {registro['repeticao']} · timeout de drenagem\n"
            f"{numero_pt(pendentes, None)} entregas pendentes ao final",
            xy=(px, py), xytext=(0.47, 0.57), textcoords="axes fraction",
            ha="left", va="top", color=ALERTA, size=10,
            bbox=dict(boxstyle="round,pad=0.35", fc="#FFF4EB", ec="none"),
            arrowprops=dict(arrowstyle="->", color=ALERTA, lw=1.15),
        )
    ax.legend(handles=legenda, loc="lower left", bbox_to_anchor=(-0.015, 1.005),
              ncol=len(legenda), frameon=False, fontsize=9, labelcolor=TEXTO)
    fig.savefig(destino / f"{nome}.png", dpi=300)
    fig.savefig(destino / f"{nome}.svg")
    plt.close(fig)


def gerar(campanha):
    linhas = ler_csv(campanha / "consolidado.csv")
    sensores = (1, 50, 100, 250, 500)
    inscritos = (1, 10, 25, 50)
    capacidades = (100, 500, 1000)
    quedas = ("10-5", "25-15", "50-30")
    s1 = agrupar(linhas, "sensores", sensores, ("aceitas_por_s", "ack_mediana_ms", "ack_p95_ms"))
    s2a = agrupar(linhas, "assinantes", inscritos, ("entrega_mediana_ms",))
    s2b = agrupar(linhas, "capacidade", capacidades, ("recuperacao_pendencias_s",))
    s3 = agrupar(linhas, "queda", quedas, ("acumuladas_no_retorno", "recuperacao_coorte_s"))
    saida = campanha / "graficos"
    saida.mkdir(exist_ok=True)
    nota_s1 = "Três repetições por configuração. Janela de 10 s. O eixo X mostra níveis de carga."
    grafico(saida, "01_sensores_vazao", "Vazão por número de sensores",
            "Um assinante · taxa configurada de 1 leitura/s por sensor",
            "Sensores simultâneos", sensores, "Publicações aceitas (mensagens/s)", s1,
            [("aceitas_por_s", "Mediana da vazão", AZUL)], nota_s1)
    grafico(saida, "02_sensores_ack", "Latência do ACK por número de sensores",
            "Um assinante · tempo da tentativa confirmada até o ACK_PUBLICACAO",
            "Sensores simultâneos", sensores, "Latência do ACK (ms, escala log)", s1,
            [("ack_mediana_ms", "Mediana por repetição", AZUL),
             ("ack_p95_ms", "p95 por repetição", ROXO)],
            "Linhas representam a mediana das três repetições de cada estatística.\n"
            "ACKs ausentes ficam fora da latência. O eixo X mostra níveis de carga.", log=True)
    grafico(saida, "03_assinantes_latencia", "Latência de chegada por assinantes",
            "Dez sensores · tempo do primeiro envio à primeira chegada no assinante",
            "Assinantes simultâneos", inscritos, "Latência de chegada (ms)", s2a,
            [("entrega_mediana_ms", "Mediana das repetições", AZUL)],
            "A janela de medição da repetição com timeout entra no cálculo.\n"
            "O losango marca a execução que ficou incompleta na drenagem.", destacar=True)
    grafico(saida, "04_capacidade_confirmacao", "Tempo para confirmar as pendências",
            "Do início da reconexão do assinante até a primeira consulta sem entregas pendentes",
            "Capacidade do broker (leituras)", ("100", "500", "1.000"),
            "Tempo de confirmação (s)", s2b,
            [("recuperacao_pendencias_s", "Mediana das repetições", VERDE)],
            "Três repetições por capacidade. O cronômetro começa após a observação planejada.")
    rotulos_queda = ("10 leituras/s\n5 s de queda", "25 leituras/s\n15 s de queda",
                     "50 leituras/s\n30 s de queda")
    nota_s3 = ("Taxa e duração da queda variaram juntas. Cada combinação teve três repetições.\n"
               "As métricas consideram o grupo de leituras pendentes no retorno.")
    grafico(saida, "05_queda_leituras_acumuladas", "Leituras acumuladas no retorno",
            "UUIDs já enfileirados que ainda aguardavam ACK ao voltar o broker",
            "Taxa configurada e duração da queda", rotulos_queda, "Leituras acumuladas", s3,
            [("acumuladas_no_retorno", "Mediana das repetições", VERDE)], nota_s3)
    grafico(saida, "06_queda_tempo_recuperacao", "Tempo de recuperação após a queda",
            "Do retorno observado do broker até o último ACK do grupo acumulado",
            "Taxa configurada e duração da queda", rotulos_queda, "Tempo de recuperação (s)", s3,
            [("recuperacao_coorte_s", "Mediana das repetições", VERDE)], nota_s3)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campanha", type=Path)
    gerar(parser.parse_args().campanha)
