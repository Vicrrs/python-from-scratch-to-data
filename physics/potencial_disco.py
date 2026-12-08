# ------------------------------------------------------------------
# Potencial eletrostatico de um disco com carga uniforme
# Reproducao da Figura 1 do artigo:
#   J. Ricardo de Sousa e Marcio Gomes,
#   "Potencial eletrostatico de discos carregados: um estudo didatico
#    com aplicacoes computacionais", RBEF v. 47, e20250178 (2025)
#
# Ideia geral:
#   O potencial do disco fora do eixo de simetria e dado pela Eq. (10)
#   do artigo:
#
#       Phi(u,z) = (2*Vo/pi) * integral de 0 a 1 de
#                  u' * K(m) / sqrt((u+u')^2 + z^2)  du'
#
#   onde
#       m = 4*u*u' / ((u+u')^2 + z^2)        (Eq. 11)
#
#   u = rho/a  -> distancia ao eixo, dividida pelo raio do disco
#   z = z/a    -> altura acima do disco, dividida pelo raio
#   Vo = Q/(2*pi*eps0*a) -> potencial no centro do disco
#
#   Essa integral nao tem resposta "fechada", entao a gente resolve
#   numericamente. Para nao depender de bibliotecas prontas, fizemos
#   duas coisas na mao:
#     1) o calculo da integral eliptica K(m)
#     2) a integral em u' (soma de retangulos, regra do ponto medio)
#
#   Bibliotecas usadas: numpy (contas com vetores) e matplotlib (grafico)
# ------------------------------------------------------------------

import numpy as np
import matplotlib.pyplot as plt


# 1) Integral eliptica completa de primeira especie K(m)
# Definicao (Eq. 6 do artigo):
#     K(m) = integral de 0 a pi/2 de  d(theta) / sqrt(1 - m*sen^2(theta))
#
# Em vez de fazer essa integral toda vez, usamos um resultado classico
# (de Gauss): K(m) pode ser calculada pela "media aritmetico-geometrica"
# (MAG) de dois numeros:
#
#     K(m) = pi / (2 * MAG(1, sqrt(1-m)))
#
# A MAG funciona assim: comecamos com a = 1 e b = sqrt(1-m) e repetimos
#     a_novo = (a + b)/2        (media aritmetica)
#     b_novo = sqrt(a * b)      (media geometrica)
# Os dois valores vao se aproximando muito rapido. Quando ficam iguais,
# esse valor comum e a MAG. Umas 20 repeticoes ja sao mais que suficientes.
#
# Conferindo com o artigo: para m = 0, b = 1, entao a MAG da 1 e
# K(0) = pi/2, que e o valor citado na Eq. (8).

def integral_eliptica_K(m):
    a = np.ones_like(m)
    b = np.sqrt(1.0 - m)
    for _ in range(20):
        a, b = (a + b) / 2.0, np.sqrt(a * b)
    return np.pi / (2.0 * a)


# 2) O que vai dentro da integral da Eq. (10)
# Para um ponto (u, z) fixo, cada anel do disco de raio u' contribui com
#     u' * K(m) / sqrt((u+u')^2 + z^2)
# Essa funcao recebe um vetor com varios valores de u' de uma vez.

def integrando(u_linha, u, z):
    denominador = (u + u_linha) ** 2 + z ** 2
    m = 4.0 * u * u_linha / denominador          # Eq. (11)
    return u_linha * integral_eliptica_K(m) / np.sqrt(denominador)


# 3) Integral numerica pela regra do ponto medio
# Dividimos o intervalo [inicio, fim] em N pedacos iguais de largura h.
# Em cada pedaco calculamos a funcao no ponto do meio e multiplicamos
# pela largura (area de um retangulo). Somando tudo, temos a integral.
#
# Por que ponto medio e nao trapezio? Quando z = 0 e u' = u, o valor de m
# vira 1 e K(m) vai para infinito (Eq. 8). Esse "infinito" e fraco (tipo
# logaritmo), entao a area continua finita, mas a funcao nao pode ser
# calculada exatamente nesse ponto. Como o ponto medio nunca usa as
# pontas do intervalo, basta quebrar a integral bem em u' = u que o
# problema some.

def integral_ponto_medio(f, inicio, fim, N=4000):
    if fim <= inicio:
        return 0.0
    h = (fim - inicio) / N
    pontos_medios = inicio + h * (np.arange(N) + 0.5)
    return h * np.sum(f(pontos_medios))


# 4) Potencial normalizado do disco: V(u,z) = Phi(u,z) / Vo
# Se o ponto esta "em cima" do disco (u < 1), quebramos a integral em
# duas partes: de 0 ate u e de u ate 1. Assim a singularidade fica
# sempre na ponta de um intervalo. Se u >= 1, nao tem problema e fazemos
# a integral de 0 a 1 direto.

def potencial_disco(u, z):
    f = lambda u_linha: integrando(u_linha, u, z)
    if 0.0 < u < 1.0:
        soma = integral_ponto_medio(f, 0.0, u) + integral_ponto_medio(f, u, 1.0)
    else:
        soma = integral_ponto_medio(f, 0.0, 1.0)
    return (2.0 / np.pi) * soma


# 5) Testes: comparar com resultados que sabemos fazer a mao
print("Teste 1 - sobre o eixo (u = 0), Eq. (12): V = sqrt(1 + z^2) - |z|")
for z in [0.0, 0.2, 0.5, 1.0]:
    numerico = potencial_disco(0.0, z)
    exato = np.sqrt(1.0 + z ** 2) - abs(z)
    print(f"   z = {z:.1f}   numerico = {numerico:.5f}   exato = {exato:.5f}")

# Longe do disco ele deve parecer uma carga pontual:
#   Phi = Q/(4*pi*eps0*r)  ->  dividindo por Vo:  V = 1/(2*r)
print("\nTeste 2 - longe do disco (u = 20, z = 0): carga pontual V = 1/(2u)")
print(f"   numerico = {potencial_disco(20.0, 0.0):.5f}   esperado = {1/40:.5f}")

# Na borda do disco (u = 1, z = 0) o artigo da (2/pi)*E(1) = 2/pi
print("\nTeste 3 - borda do disco (u = 1, z = 0): V = 2/pi")
print(f"   numerico = {potencial_disco(1.0, 0.0):.5f}   esperado = {2/np.pi:.5f}")


# 6) Grafico (Figura do artigo)
# Calculamos V para 301 valores de u entre 0 e 6, para as quatro alturas
# usadas no artigo: z = 0 (no plano do disco), 0.2, 0.5 e 1.0

valores_u = np.linspace(0.0, 6.0, 301)

alturas = [0.0, 0.2, 0.5, 1.0]
legendas = ["(a) 0.0", "(b) 0.2", "(c) 0.5", "(d) 1.0"]
estilos = ["-", "--", "-.", ":"]

plt.figure(figsize=(7, 5))

for z, legenda, estilo in zip(alturas, legendas, estilos):
    valores_V = [potencial_disco(u, z) for u in valores_u]
    plt.plot(valores_u, valores_V, estilo, color="black", linewidth=1.6,
             label=legenda)

plt.xlabel("Distancia radial normalizada  u = rho/a")
plt.ylabel("V(u,z) = Phi(u,z) / Phi(0,0)")
plt.title("Disco com distribuicao homogenea de carga")
plt.xlim(0, 6)
plt.ylim(0, 1.2)
plt.legend(title="z/a", frameon=False)
plt.tight_layout()
plt.savefig("figura1_disco.png", dpi=200)
plt.show()

"""  
O que o grafico mostra:
  - O potencial e maximo no centro do disco e diminui quando u aumenta.
  - Quanto maior z (mais longe do disco), menor o potencial.
  - Para u grande, todas as curvas se juntam: o disco visto de longe
    se comporta como uma carga pontual.
  - Na curva z = 0 o potencial NAO e constante entre u = 0 e u = 1,
    ou seja, o disco com carga uniforme nao e uma equipotencial
    (diferente de um disco condutor).
"""