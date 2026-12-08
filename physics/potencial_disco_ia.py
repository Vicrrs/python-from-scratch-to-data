import numpy as np
import matplotlib.pyplot as plt
from scipy.integrate import quad
from scipy.special import ellipk   # K(m), integral elíptica de 1ª espécie (Eq. 6)


def m_param(up, u, z):
    """Parâmetro m da integral elíptica, Eq. (11)."""
    return 4.0 * u * up / ((u + up) ** 2 + z ** 2)


def integrando(up, u, z):
    """Integrando da Eq. (10): u' K(m) / sqrt((u+u')^2 + z^2)."""
    return up * ellipk(m_param(up, u, z)) / np.sqrt((u + up) ** 2 + z ** 2)


def V_disco(u, z):
    """Potencial normalizado V(u,z) = Phi(u,z)/Vo do disco homogêneo."""
    # Para z = 0 e u <= 1, K(m) diverge (de forma logarítmica, integrável)
    # no ponto u' = u. Avisamos o integrador para tratar esse ponto com cuidado.
    pontos = [u] if (z == 0 and 0 < u < 1) else None
    valor, _ = quad(integrando, 0.0, 1.0, args=(u, z), points=pontos, limit=200)
    return (2.0 / np.pi) * valor


# ---------------- Verificações (cálculos do artigo) ----------------
# 1) Sobre o eixo (u = 0): Eq. (12)  V(z) = sqrt(1 + z^2) - |z|
for z in [0.0, 0.2, 0.5, 1.0]:
    print(f"u=0, z={z}: numérico = {V_disco(0.0, z):.6f}   "
          f"analítico Eq.(12) = {np.sqrt(1 + z**2) - abs(z):.6f}")

# 2) Longe do disco (u >> 1): carga pontual  V ~ 1/(2 r), com r = sqrt(u^2+z^2)
#    (pois Q/(4 pi eps0 r) dividido por Vo = Q/(2 pi eps0 a) dá a/(2r))
u_longe = 20.0
print(f"\nu={u_longe}, z=0: numérico = {V_disco(u_longe, 0.0):.6f}   "
      f"carga pontual = {1/(2*u_longe):.6f}")

# 3) No plano do disco, z = 0, a borda (u = 1) vale 2/pi (Eq. 27: (2/pi) E(1) = 2/pi)
print(f"u=1, z=0: numérico = {V_disco(1.0, 0.0):.6f}   2/pi = {2/np.pi:.6f}\n")


# ---------------- Gráfico (Figura 1) ----------------
u_vals = np.linspace(0.0, 6.0, 301)
casos = [(0.0, "(a) 0.0", "-"),
         (0.2, "(b) 0.2", "--"),
         (0.5, "(c) 0.5", "-."),
         (1.0, "(d) 1.0", ":")]

fig, ax = plt.subplots(figsize=(7, 5))
for z, rotulo, estilo in casos:
    V = [V_disco(u, z) for u in u_vals]
    ax.plot(u_vals, V, estilo, color="black", lw=1.6, label=rotulo)

ax.set_xlabel(r"Distância radial normalizada $u=\rho/a$", fontsize=12)
ax.set_ylabel(r"$V(u,\bar z)=\Phi(u,\bar z)/\Phi(0,0)$", fontsize=12)
ax.set_xlim(0, 6)
ax.set_ylim(0, 1.2)
ax.legend(title=r"$\bar z = z/a$", frameon=False)
ax.set_title("Disco com distribuição homogênea de carga")
plt.tight_layout()
plt.savefig("figura1_potencial_disco.png", dpi=200)
plt.show()