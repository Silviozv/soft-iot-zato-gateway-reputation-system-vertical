"""
Abertura de arquivos de resultado que podem estar compactados com gzip.

Depois da compactação, gat0.log vira gat0.log.gz. As funções abaixo aceitam o nome
original e usam o .gz quando o arquivo sem compactação não existe.
"""

import glob
import gzip
import os


def caminho_real(caminho):
    """O próprio caminho, ou caminho + '.gz', ou None se nenhum existir."""
    if os.path.exists(caminho):
        return caminho
    if os.path.exists(caminho + ".gz"):
        return caminho + ".gz"
    return None


def existe(caminho):
    return caminho_real(caminho) is not None


def abrir_texto(caminho):
    """Abre para leitura de texto, compactado ou não."""
    real = caminho_real(caminho)
    if real is None:
        raise FileNotFoundError(caminho)
    if real.endswith(".gz"):
        return gzip.open(real, "rt", errors="replace")
    return open(real, errors="replace")


def listar(pasta, padrao):
    """Arquivos que casam com o padrão (ex.: 'gat*.log'), com ou sem .gz, sem repetir."""
    nomes = set(glob.glob(os.path.join(pasta, padrao)))
    nomes |= {c[:-3] for c in glob.glob(os.path.join(pasta, padrao + ".gz"))}
    return sorted(nomes)
