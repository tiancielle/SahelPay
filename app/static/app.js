// SahelPay Ops — application web (vanilla JS, aucune dépendance externe)
"use strict";
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const fmt = (n, d = 0) => Number(n || 0).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d });
const mad = (n) => fmt(n, 2) + " MAD";
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const heure = (t) => new Date(t * 1000).toLocaleTimeString("fr-FR");
const get = (u) => fetch(u).then((r) => r.json());
const post = (u, b) => fetch(u, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(b) }).then((r) => r.json());
function ilya(t) {
  const s = Math.max(0, Math.round(Date.now() / 1000 - t));
  return s < 60 ? `il y a ${s} s` : s < 3600 ? `il y a ${Math.floor(s / 60)} min` : `il y a ${Math.floor(s / 3600)} h`;
}

function toast(msg, alerte = false) {
  const t = document.createElement("div");
  t.className = "toast" + (alerte ? " alerte" : ""); t.innerHTML = msg;
  $("#toasts").appendChild(t); setTimeout(() => t.remove(), 4200);
}
const bulle = $("#infobulle");
const montrer = (e, h) => { bulle.innerHTML = h; bulle.style.opacity = 1; bulle.style.left = e.clientX + 14 + "px"; bulle.style.top = e.clientY - 38 + "px"; };
const cacher = () => (bulle.style.opacity = 0);

const STATUTS = { INITIATED: "Initiée", AUTHORIZED: "Autorisée", COMPLETED: "Effectuée", REJECTED: "Refusée", REVERSED: "Annulée" };
const badge = (s) => `<span class="badge ${s}">${STATUTS[s] || s}</span>`;
const typeTx = (t) => `<span class="etiquette ${String(t).toLowerCase()}">${t === "P2M" ? "Paiement" : "Virement"}</span>`;
const NOMS = { appareil_partage: "Appareil partagé", cycle: "Cycle de virements", collecteur: "Compte collecteur", chaine: "Chaîne compte → commerçant", manuel: "Blocage manuel" };
const DOSSIER = { ouvert: "À examiner", bloque: "Mis en revue", faux_positif: "Faux positif" };

/* =================================================================== session */
function demarrer() {
  const connecte = sessionStorage.getItem("sp-session");
  $("#connexion").hidden = !!connecte;
  $("#appli").hidden = !connecte;
  if (connecte) { if (!location.hash) location.hash = "#/tableau-de-bord"; route(); }
}
$("#form-connexion").addEventListener("submit", (e) => {
  e.preventDefault(); sessionStorage.setItem("sp-session", $("#login-email").value); demarrer();
  toast("Bienvenue sur SahelPay Ops");
});
$("#deconnexion").addEventListener("click", () => { sessionStorage.removeItem("sp-session"); arreterMinuteries(); location.hash = ""; demarrer(); });

/* =================================================================== routeur */
let minuteries = [];
const arreterMinuteries = () => { minuteries.forEach(clearInterval); minuteries = []; };
function boucle(fn, ms) { const run = () => fn().catch((e) => console.warn(e)); run(); minuteries.push(setInterval(run, ms)); }

const PAGES = {
  "tableau-de-bord": { titre: "Tableau de bord", fil: "Supervision · 10 dernières minutes", rendre: pageTableau },
  transactions: { titre: "Transactions", fil: "Opérations · lues depuis le topic Kafka", rendre: pageTransactions },
  fraude: { titre: "Centre d'alertes", fil: "Risques · règles de l'analyse de graphe", rendre: pageFraude },
  commercants: { titre: "Commerçants", fil: "Réseau d'acceptation · 300 commerçants", rendre: pageCommercants },
  pipeline: { titre: "Pipeline & Data lake", fil: "Plateforme · Kafka → Spark → Delta Lake", rendre: pagePipeline },
  simulation: { titre: "Centre de simulation", fil: "Démonstration · trafic, fraudes, terminal de paiement", rendre: pageSimulation },
};
function route() {
  if ($("#appli").hidden) return;
  const id = (location.hash.replace("#/", "").split("?")[0]) || "tableau-de-bord";
  const p = PAGES[id] || PAGES["tableau-de-bord"];
  arreterMinuteries(); fermerTiroir();
  $$("#nav a").forEach((a) => a.classList.toggle("actif", a.dataset.page === id));
  $("#titre").textContent = p.titre; $("#fil").textContent = "SahelPay Ops · " + p.fil;
  $("#page").innerHTML = ""; p.rendre($("#page"));
  boucle(globales, 4000);
}
window.addEventListener("hashchange", route);

async function globales() {
  const [s, a] = await Promise.all([get("/api/etat"), get("/api/alertes")]);
  $$(".svc").forEach((el) => { const on = !!s[el.dataset.k]; el.classList.toggle("on", on); el.classList.toggle("off", !on); });
  $("#svc-spark").textContent = `${s.workers} workers · ${s.spark_apps.length ? s.spark_apps.join(", ") : "aucune application"}`;
  $("#svc-sim").textContent = s.simulation ? `${s.taux} évt/s` : "arrêté";
  const ouverts = a.filter((x) => x.dossier === "ouvert").length;
  $("#nav-alertes").hidden = !ouverts; $("#nav-alertes").textContent = ouverts;
}

let filtreTx = { q: "", ville: "", type: "", statut: "", page: 1 };
$("#form-recherche").addEventListener("submit", (e) => {
  e.preventDefault();
  filtreTx = { ...filtreTx, q: $("#recherche").value.trim(), page: 1 };
  if (location.hash.startsWith("#/transactions")) route(); else location.hash = "#/transactions";
});

/* =================================================================== graphiques */
function cadre(el, h) { const w = Math.max(el.clientWidth, 280); el.innerHTML = `<svg viewBox="0 0 ${w} ${h}" height="${h}"></svg>`; return [el.firstChild, w]; }
function echelle(max) {
  const p = Math.pow(10, Math.floor(Math.log10(Math.max(max, 1))));
  const pas = [1, 2, 2.5, 5, 10].map((k) => k * p).find((s) => max / s <= 4) || p * 10;
  return { max: Math.max(pas * Math.ceil(max / pas), pas), pas };
}
function courbe(el, serie) {
  const H = 220, G = 40, B = 24, T = 8;
  const [s, W] = cadre(el, H), e = echelle(Math.max(...serie, 1)), n = serie.length;
  const x = (i) => G + (i / (n - 1)) * (W - G - 6), y = (v) => T + (1 - v / e.max) * (H - T - B);
  let g = "";
  for (let v = 0; v <= e.max; v += e.pas) g += `<line class="grille-l" x1="${G}" x2="${W - 6}" y1="${y(v)}" y2="${y(v)}"/><text class="axe" x="${G - 8}" y="${y(v) + 4}" text-anchor="end">${fmt(v)}</text>`;
  [["−10 min", 0, "start"], ["−5 min", (n - 1) / 2, "middle"], ["maintenant", n - 1, "end"]].forEach(([l, i, a]) => (g += `<text class="axe" x="${x(i)}" y="${H - 6}" text-anchor="${a}">${l}</text>`));
  const pts = serie.map((v, i) => `${x(i)},${y(v)}`).join(" ");
  s.innerHTML = g + `<defs><linearGradient id="dg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#1f7a8c" stop-opacity=".22"/><stop offset="1" stop-color="#1f7a8c" stop-opacity="0"/></linearGradient></defs>
    <polygon points="${x(0)},${y(0)} ${pts} ${x(n - 1)},${y(0)}" fill="url(#dg)"/>
    <polyline points="${pts}" fill="none" stroke="var(--serie)" stroke-width="2" stroke-linejoin="round"/>
    <line class="vis" y1="${T}" y2="${H - B}" stroke="#8a989b" stroke-dasharray="3 3" opacity="0"/>
    <circle class="pt" r="4.5" fill="var(--serie)" stroke="#fff" stroke-width="2" opacity="0"/>
    <rect x="${G}" y="0" width="${W - G}" height="${H}" fill="transparent" class="zone"/>`;
  const z = $(".zone", s), vis = $(".vis", s), pt = $(".pt", s);
  z.onmousemove = (ev) => {
    const r = s.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.round((((ev.clientX - r.left) * W) / r.width - G) / (W - G - 6) * (n - 1))));
    vis.setAttribute("x1", x(i)); vis.setAttribute("x2", x(i)); vis.setAttribute("opacity", 1);
    pt.setAttribute("cx", x(i)); pt.setAttribute("cy", y(serie[i])); pt.setAttribute("opacity", 1);
    montrer(ev, `il y a ${(n - 1 - i) * 10}–${(n - i) * 10} s<br><b>${fmt(serie[i])}</b> événements · ${fmt(serie[i] / 10, 1)} évt/s`);
  };
  z.onmouseleave = () => { cacher(); vis.setAttribute("opacity", 0); pt.setAttribute("opacity", 0); };
}
function barresH(el, items, lib, val, info, fmtVal = (v) => fmt(v)) {
  if (!items.length) return (el.innerHTML = `<div class="vide">Pas encore de données sur la période.</div>`);
  const L = 104, D = 84, hb = 16, esp = 9, H = items.length * (hb + esp);
  const [s, W] = cadre(el, H), max = Math.max(...items.map(val), 1);
  s.innerHTML = items.map((it, i) => {
    const y = i * (hb + esp), w = Math.max(3, (val(it) / max) * (W - L - D));
    return `<g data-i="${i}"><text class="axe" x="${L - 10}" y="${y + 12}" text-anchor="end" style="fill:var(--texte-2)">${esc(lib(it))}</text>
      <path d="M${L},${y} h${w - 4} a4,4 0 0 1 4,4 v${hb - 8} a4,4 0 0 1 -4,4 h-${w - 4} z" fill="var(--serie)"/>
      <text class="axe" x="${L + w + 8}" y="${y + 12}" style="fill:var(--texte)">${fmtVal(val(it))}</text>
      <rect x="0" y="${y - 4}" width="${W}" height="${hb + 8}" fill="transparent"/></g>`;
  }).join("");
  $$("g", s).forEach((g) => { g.onmousemove = (ev) => montrer(ev, info(items[+g.dataset.i])); g.onmouseleave = cacher; });
}
function barresV(el, fen) {
  if (!fen.length) return (el.innerHTML = `<div class="vide">Aucune fenêtre fermée dans la table Gold : elle est alimentée par la Partie 5 (streaming Spark).</div>`);
  const H = 220, G = 48, B = 28, T = 8;
  const [s, W] = cadre(el, H), e = echelle(Math.max(...fen.map((f) => f.nb_tx), 1));
  const pas = (W - G - 6) / fen.length, bw = Math.min(54, pas * 0.62), y = (v) => T + (1 - v / e.max) * (H - T - B);
  let g = "";
  for (let v = 0; v <= e.max; v += e.pas) g += `<line class="grille-l" x1="${G}" x2="${W - 6}" y1="${y(v)}" y2="${y(v)}"/><text class="axe" x="${G - 8}" y="${y(v) + 4}" text-anchor="end">${fmt(v)}</text>`;
  g += fen.map((f, i) => {
    const x = G + i * pas + (pas - bw) / 2, h = Math.max(y(0) - y(f.nb_tx), 1);
    return `<g data-i="${i}"><path d="M${x},${y(0)} v-${Math.max(h - 4, 0)} a4,4 0 0 1 4,-4 h${bw - 8} a4,4 0 0 1 4,4 v${Math.max(h - 4, 0)} z" fill="var(--serie)"/>
      <text class="axe" x="${x + bw / 2}" y="${H - 8}" text-anchor="middle">${f.debut.slice(11, 16)}</text>
      <rect x="${G + i * pas}" y="0" width="${pas}" height="${H}" fill="transparent"/></g>`;
  }).join("");
  s.innerHTML = g;
  $$("g", s).forEach((gr) => { const f = fen[+gr.dataset.i];
    gr.onmousemove = (ev) => montrer(ev, `Fenêtre ${f.debut.slice(11, 16)} → ${f.fin.slice(11, 16)} (UTC)<br><b>${fmt(f.nb_tx)}</b> transactions · ${fmt(f.nb_completed)} effectuées<br>${mad(f.montant)} · ${f.villes} villes`);
    gr.onmouseleave = cacher; });
}
function repartition(el, items, total, pctSeul = false) {
  el.innerHTML = `<div class="repartition">${items.map(([lib, v]) => `<div class="rep-ligne"><span>${lib}</span>
    <div class="rep-barre"><i style="width:${total ? (100 * v) / total : 0}%"></i></div><span class="num">${pctSeul ? "" : fmt(v) + " · "}${total ? fmt((100 * v) / total, 0) : 0} %</span></div>`).join("")}</div>`;
}
/* dessin d'un réseau suspect (étoile autour d'un centre, ou triangle pour un cycle) */
function reseau(a, W = 220, H = 200) {
  const cx = W / 2, cy = H / 2, R = Math.min(W, H) / 2 - 22;
  const fleche = (x1, y1, x2, y2, r1, r2, col, ep) => {
    const dx = x2 - x1, dy = y2 - y1, L = Math.hypot(dx, dy) || 1;
    return `<line x1="${x1 + (dx * r1) / L}" y1="${y1 + (dy * r1) / L}" x2="${x2 - (dx * r2) / L}" y2="${y2 - (dy * r2) / L}" stroke="${col}" stroke-width="${ep}" marker-end="url(#fl-${a.type})"/>`;
  };
  let corps = "";
  if (a.type === "cycle") {
    const pos = {}; a.wallets.forEach((w, i) => { const ang = -Math.PI / 2 + (i * 2 * Math.PI) / 3; pos[w] = [cx + R * Math.cos(ang), cy + R * Math.sin(ang)]; });
    a.aretes.forEach(([s, d, n]) => { const [x1, y1] = pos[s], [x2, y2] = pos[d];
      const mx = (x1 + x2) / 2, my = (y1 + y2) / 2, dl = Math.hypot(mx - cx, my - cy) || 1;
      corps += fleche(x1, y1, x2, y2, 20, 22, "#b42318", 2.2) + `<text x="${mx + ((mx - cx) / dl) * 16}" y="${my + ((my - cy) / dl) * 16 + 4}" class="axe" text-anchor="middle" style="fill:#7a1d14;font-weight:700">${n}×</text>`; });
    a.wallets.forEach((w) => { const [x, y] = pos[w]; corps += `<circle cx="${x}" cy="${y}" r="18" fill="#f2a93b" stroke="#fff" stroke-width="2"/><text x="${x}" y="${y + 4}" text-anchor="middle" style="font-size:9px;font-weight:700;fill:#0b2f36">${w.slice(2)}</text>`; });
  } else {
    const autres = a.aretes.slice(0, 26), n = autres.length;
    autres.forEach(([s, d], i) => { const ang = (i * 2 * Math.PI) / n - Math.PI / 2, x = cx + R * Math.cos(ang), y = cy + R * Math.sin(ang);
      corps += fleche(x, y, cx, cy, 6, a.type === "appareil_partage" ? 20 : 24, "#9aa7aa", 1.2) + `<circle cx="${x}" cy="${y}" r="5.5" fill="#1f7a8c" stroke="#fff" stroke-width="1.5"><title>${s}</title></circle>`; });
    corps += a.type === "appareil_partage"
      ? `<rect x="${cx - 17}" y="${cy - 17}" width="34" height="34" rx="8" fill="#b42318"/><rect x="${cx - 6}" y="${cy - 10}" width="12" height="20" rx="2.5" fill="none" stroke="#fff" stroke-width="1.8"/><circle cx="${cx}" cy="${cy + 6.5}" r="1.3" fill="#fff"/>`
      : `<circle cx="${cx}" cy="${cy}" r="20" fill="#b42318"/><text x="${cx}" y="${cy + 4}" text-anchor="middle" style="font-size:9px;font-weight:800;fill:#fff">${esc(a.centre || "").slice(2)}</text>`;
  }
  return `<svg viewBox="0 0 ${W} ${H}" width="100%" height="${H}" class="reseau"><defs><marker id="fl-${a.type}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="${a.type === "cycle" ? "#b42318" : "#9aa7aa"}"/></marker></defs>${corps}</svg>`;
}

/* =================================================================== tiroir (fiches) */
let minuterieTiroir = null;
function ouvrirTiroir(html) { $("#tiroir").innerHTML = html; $("#tiroir").classList.add("ouvert"); $("#voile").hidden = false; }
function fermerTiroir() { clearInterval(minuterieTiroir); $("#tiroir").classList.remove("ouvert"); $("#voile").hidden = true; }
$("#voile").addEventListener("click", fermerTiroir);
document.addEventListener("keydown", (e) => e.key === "Escape" && fermerTiroir());
document.addEventListener("click", (e) => {
  const t = e.target.closest("[data-tx]"); if (t) { e.preventDefault(); return ouvrirTx(t.dataset.tx); }
  const w = e.target.closest("[data-wallet]"); if (w) { e.preventDefault(); return ouvrirWallet(w.dataset.wallet); }
  if (e.target.closest(".fermer")) fermerTiroir();
});
const lienW = (w) => (String(w).startsWith("W-") ? `<span class="lien mono" data-wallet="${esc(w)}">${esc(w)}</span>` : `<span class="mono">${esc(w)}</span>`);

async function ouvrirTx(id) {
  const dessiner = async () => {
    const f = await get("/api/tx?id=" + encodeURIComponent(id));
    if (f.erreur) return ouvrirTiroir(`<div class="tiroir-corps"><p>${esc(f.erreur)}</p></div>`);
    const plan = f.statut === "REJECTED" ? f.statuts.map((s) => s.statut) : ["INITIATED", "AUTHORIZED", "COMPLETED"];
    const vus = Object.fromEntries(f.statuts.map((s) => [s.statut, s]));
    const etapes = [...new Set([...plan, ...f.statuts.map((s) => s.statut)])];
    ouvrirTiroir(`<div class="tiroir-tete"><button class="fermer" title="Fermer"><svg><use href="#i-close"/></svg></button>
        <div>${typeTx(f.type)} &nbsp;${badge(f.statut)}</div><div class="montant">${mad(f.montant)}</div><div class="mono">${esc(f.tx_id)}</div></div>
      <div class="tiroir-corps">
        <section><h4>Parties</h4><dl class="def"><dt>Payeur</dt><dd>${lienW(f.payeur)} ${f.bloque ? `<span class="badge bloque">en revue</span>` : ""}</dd>
          <dt>Bénéficiaire</dt><dd>${f.marchand ? `${esc(f.marchand.name)} <small class="faible">(${f.marchand.category}, ${f.marchand.city})</small>` : lienW(f.beneficiaire)}</dd>
          <dt>Appareil</dt><dd class="mono">${esc(f.appareil)}</dd><dt>Canal · ville</dt><dd>${esc(f.canal)} · ${esc(f.ville)}</dd>
          <dt>Origine</dt><dd>${f.origine === "terminal" ? "Terminal de paiement / scénario (console)" : "Flux applicatif (producteur)"}</dd>
          ${f.doublons ? `<dt>Doublons reçus</dt><dd>${f.doublons} (ignorés : clé tx_id + statut)</dd>` : ""}</dl></section>
        <section><h4>Cycle de vie · relu depuis Kafka</h4><ul class="chrono">${etapes.map((s) => {
          const v = vus[s]; const cls = v ? (s === "REJECTED" ? "rejet" : "fait") : "attente";
          return `<li class="${cls}"><b>${STATUTS[s] || s}</b><small>${v ? `${heure(v.t)} · partition ${v.partition}, offset ${fmt(v.offset)} · event_time ${esc(v.event_time)}` : "en attente de l'événement…"}</small></li>`;
        }).join("")}</ul></section>
        <section><h4>Dernières opérations du payeur</h4>${f.historique_payeur.length ? `<table class="table"><tbody>${f.historique_payeur.map((h) =>
          `<tr class="clic" data-tx="${h.tx_id}"><td class="faible">${heure(h.debut)}</td><td>${typeTx(h.type)}</td><td class="mono">${esc(h.beneficiaire)}</td><td class="num">${fmt(h.montant, 2)}</td><td>${badge(h.statut)}</td></tr>`).join("")}</tbody></table>` : `<div class="vide">Aucune autre opération dans la fenêtre de lecture.</div>`}</section>
        <section><h4>Actions</h4><div class="actions">${f.bloque
          ? `<button class="btn secondaire" id="act-debloquer">Lever la revue de ${esc(f.payeur)}</button>`
          : `<button class="btn danger" id="act-bloquer">Mettre ${esc(f.payeur)} en revue</button>`}</div>
          <p class="note">Pendant la revue, les paiements suivants du wallet sont suspendus (statut REJECTED publié dans Kafka) jusqu'à la décision de l'équipe. Une mise en revue n'est pas une conclusion de fraude.</p></section>
      </div>`);
    const b = $("#act-bloquer"), d = $("#act-debloquer");
    if (b) b.onclick = async () => { await post("/api/dossier", { type: "manuel", entite: f.payeur, action: "bloquer", wallets: [f.payeur] }); toast(`Wallet <b>${f.payeur}</b> mis en revue`, true); dessiner(); };
    if (d) d.onclick = async () => { await post("/api/dossier", { type: "manuel", entite: f.payeur, action: "rouvrir", wallets: [f.payeur] }); toast(`Revue levée pour <b>${f.payeur}</b>`); dessiner(); };
    return f;
  };
  clearInterval(minuterieTiroir);
  const f = await dessiner();
  if (f && !["COMPLETED", "REJECTED"].includes(f.statut)) minuterieTiroir = setInterval(dessiner, 1200);
}

async function ouvrirWallet(w) {
  clearInterval(minuterieTiroir);
  const f = await get("/api/wallet?id=" + encodeURIComponent(w));
  ouvrirTiroir(`<div class="tiroir-tete"><button class="fermer" title="Fermer"><svg><use href="#i-close"/></svg></button>
      <div>Wallet ${f.bloque ? `<span class="badge bloque">en revue</span>` : `<span class="badge COMPLETED">actif</span>`}</div>
      <div class="montant mono">${esc(f.wallet)}</div><div class="mono">${f.appareils.length} appareil(s) : ${f.appareils.map(esc).join(", ") || "—"}</div></div>
    <div class="tiroir-corps">
      <section><h4>Sur la fenêtre de lecture</h4><dl class="def"><dt>Envoyé (effectué)</dt><dd>${mad(f.envoye)}</dd><dt>Reçu (effectué)</dt><dd>${mad(f.recu)}</dd>
        ${f.bloque ? `<dt>Motif de la mise en revue</dt><dd>${esc(f.bloque.motif)}</dd>` : ""}</dl></section>
      <section><h4>Opérations</h4>${f.transactions.length ? `<table class="table"><tbody>${f.transactions.map((h) =>
        `<tr class="clic" data-tx="${h.tx_id}"><td class="faible">${heure(h.debut)}</td><td>${h.payeur === f.wallet ? "↑ envoi" : "↓ reçu"}</td><td class="mono">${esc(h.payeur === f.wallet ? h.beneficiaire : h.payeur)}</td><td class="num">${fmt(h.montant, 2)}</td><td>${badge(h.statut)}</td></tr>`).join("")}</tbody></table>` : `<div class="vide">Aucune opération lue pour ce wallet.</div>`}</section>
      <section><h4>Actions</h4>${f.bloque ? `<button class="btn secondaire" id="w-debloquer">Lever la revue</button>` : `<button class="btn danger" id="w-bloquer">Mettre ce wallet en revue</button>`}</section>
    </div>`);
  const b = $("#w-bloquer"), d = $("#w-debloquer");
  if (b) b.onclick = async () => { await post("/api/dossier", { type: "manuel", entite: w, action: "bloquer", wallets: [w] }); toast(`Wallet <b>${w}</b> mis en revue`, true); ouvrirWallet(w); };
  if (d) d.onclick = async () => { await post("/api/dossier", { type: "manuel", entite: w, action: "rouvrir", wallets: [w] }); toast(`Revue levée pour <b>${w}</b>`); ouvrirWallet(w); };
}

/* =================================================================== pages */
function pageTableau(el) {
  el.innerHTML = `
    <div class="kpis">
      <div class="kpi accent"><span>Volume encaissé</span><b id="k-montant">—</b><em>MAD · paiements effectués</em></div>
      <div class="kpi"><span>Transactions</span><b id="k-tx">—</b><em>initiées</em></div>
      <div class="kpi"><span>Taux de succès</span><b id="k-succes">—</b><em>effectuées / initiées</em></div>
      <div class="kpi"><span>Taux de rejet</span><b id="k-rejet">—</b><em>refusées / initiées</em></div>
      <div class="kpi"><span>Panier moyen</span><b id="k-panier">—</b><em>MAD par opération</em></div>
      <div class="kpi"><span>Wallets actifs</span><b id="k-wallets">—</b><em>payeurs distincts</em></div>
    </div>
    <div class="grille g-21">
      <div class="carte"><div class="carte-tete"><div><h2>Débit du topic <code>transactions</code></h2><small>événements par tranche de 10 s</small></div><div class="direct"><span class="point"></span><span id="k-debit">—</span></div></div><div class="graphe" id="c-debit"></div></div>
      <div class="carte"><div class="carte-tete"><div><h2>Cycle de vie des événements</h2><small>répartition par statut</small></div></div><div id="c-statuts"></div>
        <div class="carte-tete" style="margin-top:22px"><div><h2>Canaux</h2><small>transactions initiées</small></div></div><div id="c-canaux"></div></div>
    </div>
    <div class="grille g-2">
      <div class="carte"><div class="carte-tete"><div><h2>Activité par ville</h2><small>transactions initiées</small></div></div><div class="graphe" id="c-villes"></div></div>
      <div class="carte"><div class="carte-tete"><div><h2>Meilleurs commerçants</h2><small>montant encaissé</small></div><a href="#/commercants">Tout voir →</a></div>
        <table class="table"><thead><tr><th>Commerçant</th><th>Catégorie</th><th>Ville</th><th class="num">Opérations</th><th class="num">Montant</th></tr></thead><tbody id="t-top"></tbody></table></div>
    </div>
    <div class="grille g-12">
      <div class="carte"><div class="carte-tete"><div><h2>Alertes récentes</h2><small>règles de détection sur les 15 dernières minutes : cas à examiner</small></div><a href="#/fraude">Centre d'alertes →</a></div><div id="d-alertes"></div></div>
      <div class="carte"><div class="carte-tete"><div><h2>Couche Gold · <code>kpi_city_10min</code></h2><small id="gold-info">table Delta Lake alimentée par Spark Structured Streaming</small></div></div><div class="graphe" id="c-gold"></div></div>
    </div>`;
  boucle(async () => {
    const k = await get("/api/kpi");
    $("#k-montant").textContent = fmt(k.montant_10min); $("#k-tx").textContent = fmt(k.tx_10min);
    $("#k-succes").textContent = fmt(k.taux_succes * 100, 1) + " %"; $("#k-rejet").textContent = fmt(k.taux_rejet * 100, 1) + " %";
    $("#k-panier").textContent = fmt(k.panier_moyen, 2); $("#k-wallets").textContent = fmt(k.wallets_actifs);
    $("#k-debit").textContent = fmt(k.debit, 1) + " évt/s";
    courbe($("#c-debit"), k.serie);
    const st = k.statuts, tot = Object.values(st).reduce((a, b) => a + b, 0);
    repartition($("#c-statuts"), ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"].map((s) => [badge(s), st[s] || 0]), tot);
    const ca = k.canaux, tc = Object.values(ca).reduce((a, b) => a + b, 0);
    repartition($("#c-canaux"), [["Application", ca.APP || 0], ["QR code", ca.QR || 0], ["USSD", ca.USSD || 0]], tc);
    barresH($("#c-villes"), k.villes, (v) => v.ville, (v) => v.tx, (v) => `<b>${v.ville}</b><br>${fmt(v.tx)} initiées · ${fmt(v.completed)} effectuées<br>${mad(v.montant)} · ${fmt(v.rejets)} refusées`);
    $("#t-top").innerHTML = k.top_marchands.length ? k.top_marchands.map((m) => `<tr><td><b>${esc(m.nom)}</b></td><td class="faible">${esc(m.categorie)}</td><td>${esc(m.ville)}</td><td class="num">${fmt(m.tx)}</td><td class="num">${fmt(m.montant, 2)}</td></tr>`).join("")
      : `<tr><td colspan="5"><div class="vide">Aucun paiement commerçant sur la période.</div></td></tr>`;
  }, 2500);
  boucle(async () => {
    const a = await get("/api/alertes");
    $("#d-alertes").innerHTML = a.length ? `<table class="table"><tbody>${a.slice(0, 5).map((x) => `<tr class="clic" onclick="location.hash='#/fraude'">
      <td><b>${NOMS[x.type]}</b><br><span class="mono faible">${esc(x.entite)}</span></td><td class="num"><b>${fmt(x.valeur)}</b><br><small class="faible">seuil ${x.seuil}</small></td><td>${`<span class="badge ${x.dossier}">${DOSSIER[x.dossier]}</span>`}</td></tr>`).join("")}</tbody></table>`
      : `<div class="vide">Aucune alerte. Le centre de simulation permet d'injecter un scénario de fraude.</div>`;
  }, 4000);
  boucle(async () => {
    const g = await get("/api/gold");
    if (g.erreur) return ($("#c-gold").innerHTML = `<div class="vide">Gold indisponible : ${esc(g.erreur)}</div>`);
    $("#gold-info").textContent = `Delta Lake · ${g.versions} versions · ${fmt(g.lignes)} lignes (fenêtre × ville) · transactions initiées par fenêtre de 10 min`;
    barresV($("#c-gold"), g.fenetres);
  }, 20000);
}

function pageTransactions(el) {
  el.innerHTML = `<div class="carte">
    <div class="filtres">
      <input class="champ large" id="f-q" placeholder="N° de transaction, wallet, commerçant (M-…), appareil" value="${esc(filtreTx.q)}">
      <select class="champ" id="f-ville"><option value="">Toutes les villes</option>${["Casablanca", "Rabat", "Marrakech", "Fes", "Tanger", "Agadir", "Oujda", "Kenitra", "Tetouan", "Meknes"].map((v) => `<option ${filtreTx.ville === v ? "selected" : ""}>${v}</option>`).join("")}</select>
      <select class="champ" id="f-type"><option value="">Tous les types</option><option value="P2M" ${filtreTx.type === "P2M" ? "selected" : ""}>Paiement commerçant</option><option value="P2P" ${filtreTx.type === "P2P" ? "selected" : ""}>Virement entre wallets</option></select>
      <select class="champ" id="f-statut"><option value="">Tous les statuts</option>${Object.entries(STATUTS).map(([k, v]) => `<option value="${k}" ${filtreTx.statut === k ? "selected" : ""}>${v}</option>`).join("")}</select>
      <button class="btn secondaire" id="f-reset">Réinitialiser</button>
    </div>
    <div class="defile"><table class="table"><thead><tr><th>Heure</th><th>Transaction</th><th>Type</th><th>Payeur</th><th>Bénéficiaire</th><th>Ville</th><th>Canal</th><th class="num">Montant (MAD)</th><th>Statut</th></tr></thead><tbody id="t-tx"></tbody></table></div>
    <div class="pagination"><span id="p-info"></span><div><button class="btn secondaire petit" id="p-prec">← Précédent</button><button class="btn secondaire petit" id="p-suiv">Suivant →</button></div></div>
  </div>`;
  const maj = () => { filtreTx = { q: $("#f-q").value.trim(), ville: $("#f-ville").value, type: $("#f-type").value, statut: $("#f-statut").value, page: 1 }; charger(); };
  let attente; $("#f-q").addEventListener("input", () => { clearTimeout(attente); attente = setTimeout(maj, 300); });
  ["#f-ville", "#f-type", "#f-statut"].forEach((s) => $(s).addEventListener("change", maj));
  $("#f-reset").onclick = () => { filtreTx = { q: "", ville: "", type: "", statut: "", page: 1 }; $("#recherche").value = ""; route(); };
  $("#p-prec").onclick = () => { if (filtreTx.page > 1) { filtreTx.page--; charger(); } };
  $("#p-suiv").onclick = () => { filtreTx.page++; charger(); };
  const vus = new Set();
  async function charger() {
    const p = new URLSearchParams({ ...filtreTx, taille: 25 });
    const r = await get("/api/transactions?" + p);
    const pages = Math.max(1, Math.ceil(r.total / 25));
    if (filtreTx.page > pages) filtreTx.page = pages;
    $("#p-info").textContent = `${fmt(r.total)} transactions · page ${filtreTx.page} / ${pages}`;
    $("#p-prec").disabled = filtreTx.page <= 1; $("#p-suiv").disabled = filtreTx.page >= pages;
    const premier = !vus.size;
    $("#t-tx").innerHTML = r.lignes.length ? r.lignes.map((t) => {
      const neuf = !premier && !vus.has(t.tx_id); vus.add(t.tx_id);
      return `<tr class="clic ${t.origine === "terminal" ? "terminal" : ""} ${neuf ? "nouveau" : ""}" data-tx="${t.tx_id}"><td class="faible">${heure(t.debut)}</td><td class="mono">${esc(t.tx_id)}</td><td>${typeTx(t.type)}</td>
        <td class="mono">${esc(t.payeur)}${t.bloque ? ' <span class="badge bloque">en revue</span>' : ""}</td><td>${t.beneficiaire_nom ? esc(t.beneficiaire_nom) : `<span class="mono">${esc(t.beneficiaire)}</span>`}</td>
        <td>${esc(t.ville)}</td><td class="faible">${esc(t.canal)}</td><td class="num"><b>${fmt(t.montant, 2)}</b></td><td>${badge(t.statut)}</td></tr>`;
    }).join("") : `<tr><td colspan="9"><div class="vide">Aucune transaction ne correspond aux filtres.</div></td></tr>`;
  }
  boucle(charger, 3000);
}

let ongletFraude = "direct";
function pageFraude(el) {
  el.innerHTML = `<div class="bandeau">
      <div class="kpi accent"><span>Dossiers ouverts</span><b id="f-ouverts">—</b><em>à examiner</em></div>
      <div class="kpi"><span>Wallets en revue</span><b id="f-bloques">—</b><em>paiements suspendus</em></div>
      <div class="kpi"><span>Paiements suspendus</span><b id="f-rejets">—</b><em>depuis des wallets en revue (15 min)</em></div>
      <div class="kpi"><span>Faux positifs</span><b id="f-fp">—</b><em>classés par l'équipe</em></div>
    </div>
    <div class="onglets"><button data-o="direct">Détection temps réel</button><button data-o="graphe">Analyse de graphe (GraphFrames)</button></div>
    <div id="f-contenu"></div>
    <div class="carte"><div class="carte-tete"><div><h2>Wallets en revue</h2><small>leurs paiements sont suspendus pendant l'examen ; aucune conclusion de fraude n'est tirée automatiquement</small></div></div><div id="f-liste-bloques"></div></div>`;
  $$(".onglets button").forEach((b) => { b.classList.toggle("actif", b.dataset.o === ongletFraude); b.onclick = () => { ongletFraude = b.dataset.o; route(); }; });
  const carte = (a, direct) => `<div class="carte dossier ${a.dossier || ""}">
      <div><div style="display:flex;gap:8px;align-items:center">${direct ? `<span class="badge ${a.dossier}">${DOSSIER[a.dossier]}</span><small class="faible">${ilya(a.vu)}</small>` : `<span class="etiquette">Partie 6 · batch</span>`}</div>
        <h3>${NOMS[a.type] || a.type}</h3><div class="mono faible">${esc(a.entite)}</div>
        <div class="regle">Règle : ${esc(a.regle)}</div>
        <div class="mesure"><b>${fmt(a.valeur)}</b><span>${a.type === "cycle" ? "virements minimum par arête" : a.type === "collecteur" ? "émetteurs distincts" : "wallets distincts"}${a.seuil ? ` · seuil ${a.seuil}` : ""}</span></div>
        ${a.seuil ? `<div class="jauge"><i style="width:${Math.min(100, (100 * a.valeur) / (a.seuil * 3))}%"></i><em style="left:${100 / 3}%"></em></div>` : ""}
        <div class="note">${esc(a.detail)}</div>
        <div class="wallets" style="margin-top:8px">${(a.wallets || []).slice(0, 14).map((w) => `<code class="lien" data-wallet="${esc(w)}">${esc(w)}</code>`).join("")}${(a.wallets || []).length > 14 ? `<code>+${a.wallets.length - 14}</code>` : ""}</div>
        ${direct ? `<div class="actions">${a.dossier === "ouvert"
          ? `<button class="btn danger petit" data-act="bloquer">Mettre ${a.wallets.filter((w) => w.startsWith("W-")).length} wallet(s) en revue</button><button class="btn secondaire petit" data-act="faux_positif">Classer faux positif</button>`
          : `<button class="btn secondaire petit" data-act="rouvrir">Rouvrir le dossier</button>`}${a.rejets ? `<span class="note">${a.rejets} paiement(s) suspendu(s) depuis la mise en revue</span>` : ""}</div>` : ""}
      </div>
      <div>${a.aretes ? reseau(a) : reseauBatch(a)}</div></div>`;
  async function charger() {
    const [al, bl] = await Promise.all([get("/api/alertes"), get("/api/bloques")]);
    $("#f-ouverts").textContent = al.filter((a) => a.dossier === "ouvert").length;
    $("#f-bloques").textContent = bl.length;
    $("#f-rejets").textContent = al.reduce((s, a) => s + (a.rejets || 0), 0);
    $("#f-fp").textContent = al.filter((a) => a.dossier === "faux_positif").length;
    $("#f-liste-bloques").innerHTML = bl.length ? `<table class="table"><thead><tr><th>Wallet</th><th>Motif</th><th>Depuis</th><th></th></tr></thead><tbody>${bl.map((b) =>
      `<tr><td>${lienW(b.wallet)}</td><td>${esc(b.motif)}</td><td class="faible">${ilya(b.depuis)}</td><td class="num"><button class="btn secondaire petit" data-deb="${esc(b.wallet)}">Lever la revue</button></td></tr>`).join("")}</tbody></table>`
      : `<div class="vide">Aucun wallet en revue.</div>`;
    $$("[data-deb]").forEach((b) => (b.onclick = async () => { await post("/api/dossier", { type: "manuel", entite: b.dataset.deb, action: "rouvrir", wallets: [b.dataset.deb] }); charger(); }));
    if (ongletFraude !== "direct") return;
    $("#f-contenu").innerHTML = al.length ? `<div class="dossiers">${al.map((a) => carte(a, true)).join("")}</div>`
      : `<div class="carte"><div class="vide">Aucune alerte sur les 15 dernières minutes du flux.<br>Injectez un scénario depuis le <a href="#/simulation">centre de simulation</a> : l'alerte apparaît dès que les événements sont relus du topic Kafka.</div></div>`;
    $$(".dossier").forEach((c, i) => $$("[data-act]", c).forEach((b) => (b.onclick = async () => {
      const a = al[i];
      await post("/api/dossier", { type: a.type, entite: a.entite, action: b.dataset.act, wallets: a.wallets });
      toast(b.dataset.act === "bloquer" ? `Dossier <b>${NOMS[a.type]}</b> : ${a.wallets.filter((w) => w.startsWith("W-")).length} wallet(s) mis en revue` : b.dataset.act === "faux_positif" ? "Dossier classé faux positif" : "Dossier rouvert", b.dataset.act === "bloquer");
      charger();
    })));
  }
  async function chargerGraphe() {
    if (ongletFraude !== "graphe") return;
    const g = await get("/api/graphe");
    $("#f-contenu").innerHTML = g.erreur ? `<div class="carte"><div class="vide">${esc(g.erreur)}</div></div>`
      : `<div class="carte" style="margin-bottom:20px"><p class="note" style="margin:0">Résultats exportés par <code>partie6_graphframes.ipynb</code> dans <code>s3a://lake/gold/graph_analysis/</code> (partitionné par type d'anomalie) : graphe de 5 181 sommets et 17 320 arêtes construit depuis le Silver historique, motifs <code>find()</code> et degrés, mêmes seuils que la détection temps réel.</p></div>
        <div class="dossiers">${g.map((a) => carte(a, false)).join("")}</div>`;
  }
  boucle(charger, 3000);
  if (ongletFraude === "graphe") boucle(chargerGraphe, 60000);
}
function reseauBatch(a) {
  const w = a.wallets || [];
  if (a.type === "cycle") return reseau({ type: "cycle", wallets: w, aretes: [[w[0], w[1], a.valeur], [w[1], w[2], a.valeur], [w[2], w[0], a.valeur]] });
  if (a.type === "collecteur") return reseau({ type: "collecteur", centre: a.entite, aretes: Array.from({ length: a.valeur }, (_, i) => ["s" + i, a.entite, 1]) });
  return reseau({ type: "appareil_partage", centre: a.entite, aretes: w.map((x) => [x, a.entite, 1]) });
}

let filtreM = { q: "", ville: "", page: 1, tri: "montant" };
function pageCommercants(el) {
  el.innerHTML = `<div class="grille g-12">
      <div class="carte"><div class="carte-tete"><div><h2>Par catégorie</h2><small>montant encaissé depuis l'ouverture de la console</small></div></div><div class="graphe" id="c-cat"></div>
        <div class="carte-tete" style="margin-top:22px"><div><h2>Réseau par ville</h2><small>commerçants affiliés et part du montant encaissé</small></div></div><div id="c-mville"></div></div>
      <div class="carte"><div class="filtres">
          <input class="champ large" id="m-q" placeholder="Nom ou identifiant (M-…)" value="${esc(filtreM.q)}">
          <select class="champ" id="m-ville"><option value="">Toutes les villes</option>${["Casablanca", "Rabat", "Marrakech", "Fes", "Tanger", "Agadir", "Oujda", "Kenitra", "Tetouan", "Meknes"].map((v) => `<option ${filtreM.ville === v ? "selected" : ""}>${v}</option>`).join("")}</select>
          <select class="champ" id="m-tri"><option value="montant">Trier par montant</option><option value="tx">Trier par opérations</option><option value="clients">Trier par clients</option><option value="merchant_id">Trier par identifiant</option></select></div>
        <div class="defile"><table class="table"><thead><tr><th>Commerçant</th><th>Catégorie</th><th>Ville</th><th class="num">Opérations</th><th class="num">Clients</th><th class="num">Refusées</th><th class="num">Montant (MAD)</th></tr></thead><tbody id="t-m"></tbody></table></div>
        <div class="pagination"><span id="m-info"></span><div><button class="btn secondaire petit" id="m-prec">← Précédent</button><button class="btn secondaire petit" id="m-suiv">Suivant →</button></div></div></div>
    </div>`;
  $("#m-tri").value = filtreM.tri;
  const maj = () => { filtreM = { q: $("#m-q").value.trim().toLowerCase(), ville: $("#m-ville").value, tri: $("#m-tri").value, page: 1 }; charger(); };
  $("#m-q").addEventListener("input", maj); $("#m-ville").addEventListener("change", maj); $("#m-tri").addEventListener("change", maj);
  $("#m-prec").onclick = () => { if (filtreM.page > 1) { filtreM.page--; charger(); } };
  $("#m-suiv").onclick = () => { filtreM.page++; charger(); };
  async function charger() {
    const d = await get("/api/marchands");
    barresH($("#c-cat"), d.categories, (c) => c.categorie, (c) => c.montant, (c) => `<b>${c.categorie}</b><br>${fmt(c.marchands)} commerçants · ${fmt(c.tx)} opérations<br>${mad(c.montant)}`, (v) => fmt(v));
    const pv = {}; d.marchands.forEach((m) => { pv[m.city] = pv[m.city] || [0, 0]; pv[m.city][0]++; pv[m.city][1] += m.montant; });
    const totM = Object.values(pv).reduce((a, v) => a + v[1], 0);
    repartition($("#c-mville"), Object.entries(pv).sort((a, b) => b[1][1] - a[1][1]).map(([v, [n, mt]]) => [`${v} <small class="faible">· ${n}</small>`, Math.round(mt)]), totM, true);
    let l = d.marchands.filter((m) => (!filtreM.ville || m.city === filtreM.ville) && (!filtreM.q || m.name.toLowerCase().includes(filtreM.q) || m.merchant_id.toLowerCase().includes(filtreM.q)));
    l.sort((a, b) => (filtreM.tri === "merchant_id" ? a.merchant_id.localeCompare(b.merchant_id) : b[filtreM.tri] - a[filtreM.tri]));
    const pages = Math.max(1, Math.ceil(l.length / 15)); if (filtreM.page > pages) filtreM.page = pages;
    $("#m-info").textContent = `${fmt(l.length)} commerçants · page ${filtreM.page} / ${pages}`;
    $("#m-prec").disabled = filtreM.page <= 1; $("#m-suiv").disabled = filtreM.page >= pages;
    $("#t-m").innerHTML = l.slice((filtreM.page - 1) * 15, filtreM.page * 15).map((m) => `<tr class="clic" data-m="${m.merchant_id}"><td><b>${esc(m.name)}</b><br><span class="mono faible">${m.merchant_id}</span></td>
      <td>${esc(m.category)}</td><td>${esc(m.city)}</td><td class="num">${fmt(m.tx)}</td><td class="num">${fmt(m.clients)}</td><td class="num">${fmt(m.rejets)}</td><td class="num"><b>${fmt(m.montant, 2)}</b></td></tr>`).join("");
    $$("[data-m]").forEach((r) => (r.onclick = () => { filtreTx = { q: r.dataset.m, ville: "", type: "P2M", statut: "", page: 1 }; location.hash = "#/transactions"; }));
  }
  boucle(charger, 5000);
}

function pagePipeline(el) {
  el.innerHTML = `<div class="carte"><div class="carte-tete"><div><h2>Architecture de la plateforme</h2><small>chaque bloc est lu en direct sur le service correspondant</small></div></div>
      <div class="flux-archi" id="archi"></div></div>
    <div class="grille g-2">
      <div class="carte"><div class="carte-tete"><div><h2>Kafka · topic <code>transactions</code></h2><small>messages par partition (clé = tx_id)</small></div></div><div id="p-kafka"></div></div>
      <div class="carte"><div class="carte-tete"><div><h2>Cluster Spark</h2><small>maître spark://spark-master:7077</small></div></div><div id="p-spark"></div></div>
    </div>
    <div class="carte"><div class="carte-tete"><div><h2>Data lake MinIO · architecture médaillon</h2><small>objets stockés dans le bucket <code>lake</code></small></div></div><div class="defile"><table class="table"><thead><tr><th>Couche</th><th>Chemin</th><th>Contenu</th><th class="num">Fichiers</th><th class="num">Taille</th><th>Dernière écriture</th></tr></thead><tbody id="p-lac"></tbody></table></div></div>`;
  const taille = (o) => (o > 1e6 ? fmt(o / 1e6, 1) + " Mo" : fmt(o / 1e3, 0) + " ko");
  boucle(async () => {
    const [d, s] = await Promise.all([get("/api/pipeline"), get("/api/etat")]);
    const k = Array.isArray(d.kafka) ? d.kafka : [], tot = k.reduce((a, p) => a + p.messages, 0);
    const sp = d.spark || {}, lac = Array.isArray(d.lac) ? d.lac : [];
    const silver = lac.find((c) => c.nom === "Silver") || {}, gold = lac.find((c) => c.nom === "Gold · KPI") || {};
    const noeud = (titre, sous, gros, on, detail) => `<div class="noeud"><span class="etat"><span class="pastille ${on ? "on" : "off"}"></span></span><h4>${titre}</h4><small>${sous}</small><div class="gros">${gros}</div><small>${detail}</small></div>`;
    $("#archi").innerHTML =
      noeud("API de paiement", "producer.py + terminal", s.simulation ? `${s.taux} évt/s` : "—", s.simulation, s.simulation ? "trafic simulé actif" : "trafic automatique arrêté") +
      noeud("Apache Kafka", "topic transactions · 3 partitions", fmt(tot), s.kafka, "messages conservés") +
      noeud("Spark Streaming", `${(sp.workers || []).length} workers · ${sp.coeurs || 0} cœurs`, `${(sp.actives || []).length} app.`, s.spark, (sp.actives || []).map((a) => a.nom).join(", ") || "aucune application active") +
      noeud("Delta Lake (MinIO)", "Bronze · Silver · Gold", fmt(lac.reduce((a, c) => a + c.fichiers, 0)), s.minio, `Silver ${fmt(silver.fichiers)} fichiers · Gold ${fmt(gold.fichiers)}`) +
      noeud("SahelPay Ops", "cette console", fmt(d.consommes), true, "événements relus depuis l'ouverture");
    $("#p-kafka").innerHTML = k.length ? `<div class="repartition">${k.map((p) => `<div class="rep-ligne"><span>Partition ${p.partition}</span><div class="rep-barre"><i style="width:${tot ? (100 * p.messages) / Math.max(...k.map((x) => x.messages)) : 0}%"></i></div><span class="num">${fmt(p.messages)}</span></div>`).join("")}</div>
      <p class="note">Offsets ${k.map((p) => `p${p.partition} : ${fmt(p.debut)} → ${fmt(p.fin)}`).join(" · ")}. Les requêtes Spark relisent ces offsets depuis leur checkpoint : une reprise après arrêt repart exactement du dernier offset validé (Partie 5).</p>`
      : `<div class="vide">Kafka indisponible.</div>`;
    $("#p-spark").innerHTML = sp.workers ? `<table class="table"><thead><tr><th>Worker</th><th>État</th><th class="num">Cœurs utilisés</th><th class="num">Mémoire</th></tr></thead><tbody>${sp.workers.map((w) =>
      `<tr><td class="mono">${esc(w.id.split("-").slice(-2).join(":"))}</td><td><span class="badge ${w.etat === "ALIVE" ? "COMPLETED" : "REJECTED"}">${w.etat}</span></td><td class="num">${w.coeurs_utilises} / ${w.coeurs}</td><td class="num">${fmt(w.memoire)} Mo</td></tr>`).join("")}</tbody></table>
      <h4 style="margin:16px 0 8px;font-size:12px;color:var(--texte-3);text-transform:uppercase">Applications récentes</h4>
      <table class="table"><tbody>${[...(sp.actives || []).map((a) => `<tr><td>${esc(a.nom)}</td><td><span class="badge AUTHORIZED">en cours</span></td><td class="num">${a.coeurs} cœurs</td></tr>`),
        ...(sp.terminees || []).map((a) => `<tr><td>${esc(a.nom)}</td><td><span class="badge INITIATED">${a.etat.toLowerCase()}</span></td><td class="num faible">${fmt(a.duree_s / 60, 0)} min</td></tr>`)].join("")}</tbody></table>`
      : `<div class="vide">Spark indisponible.</div>`;
    $("#p-lac").innerHTML = lac.map((c) => `<tr><td><b>${esc(c.nom)}</b></td><td class="mono faible">${esc(c.chemin)}</td><td>${esc(c.role)}</td><td class="num">${fmt(c.fichiers)}</td><td class="num">${taille(c.octets)}</td><td class="faible">${c.maj ? new Date(c.maj).toLocaleString("fr-FR") : "—"}</td></tr>`).join("");
  }, 5000);
}

let terminal = { type: "P2M", ville: "Casablanca" };
let marchands = [];
function pageSimulation(el) {
  el.innerHTML = `<div class="grille g-2">
      <div class="carte"><div class="carte-tete"><div><h2>Trafic automatique</h2><small>lance <code>scripts/producer.py --mode kafka</code> : clients, commerçants, retards, doublons et 3 % de fraudes</small></div><span id="s-etat"></span></div>
        <label class="note" for="s-taux">Débit cible : <b id="s-taux-val">20</b> événements par seconde</label>
        <input type="range" class="curseur" id="s-taux" min="5" max="100" step="5" value="20">
        <div style="display:flex;gap:10px;margin-top:12px"><button class="btn primaire" id="s-start">▶ Démarrer le trafic</button><button class="btn secondaire" id="s-stop">■ Arrêter</button></div>
        <p class="note" id="s-info"></p></div>
      <div class="carte"><div class="carte-tete"><div><h2>Journal d'activité</h2><small>actions de l'équipe et de la simulation</small></div></div><ul class="journal" id="s-journal"></ul></div>
    </div>
    <div class="carte"><div class="carte-tete"><div><h2>Injecter un scénario de fraude</h2><small>publie une rafale de transactions dans Kafka, avec les identifiants du générateur (mêmes cas que la Partie 6)</small></div></div>
      <div class="grille g-3">
        <div class="scenario"><h3>Appareil partagé</h3><p>12 wallets (W-90001 à W-90012) paient depuis le même téléphone <code>D-SHARED01</code> : comptes mules ou prise de contrôle.</p><button class="btn soleil" data-sc="appareil_partage">Injecter · 12 paiements</button></div>
        <div class="scenario"><h3>Cycle de virements</h3><p>W-91001 → W-91002 → W-91003 → W-91001, trois tours d'environ 1 000 MAD : l'argent tourne en boucle pour brouiller son origine.</p><button class="btn soleil" data-sc="cycle">Injecter · 9 virements</button></div>
        <div class="scenario"><h3>Compte collecteur</h3><p>25 comptes envoient de petits montants (10 à 50 MAD) vers W-92000 : agrégation typique d'un réseau de mules.</p><button class="btn soleil" data-sc="collecteur">Injecter · 25 virements</button></div>
      </div></div>
    <div class="grille g-2">
      <div class="carte"><div class="carte-tete"><div><h2>Terminal de paiement</h2><small>saisir une opération comme le ferait l'application cliente</small></div><div class="bascule" id="t-type"><button data-t="P2M">Paiement commerçant</button><button data-t="P2P">Virement</button></div></div>
        <form class="form-grille" id="t-form">
          <label>Wallet payeur<input class="champ mono" id="t-payeur" value="W-10777"></label>
          <label>Canal<select class="champ" id="t-canal"><option value="APP">Application</option><option value="QR">QR code</option><option value="USSD">USSD</option></select></label>
          <label class="p2m">Ville du commerçant<select class="champ" id="t-ville"></select></label>
          <label class="p2m">Commerçant<select class="champ" id="t-marchand"></select></label>
          <label class="p2p plein">Wallet bénéficiaire<input class="champ mono" id="t-dest" value="W-10123"></label>
          <label>Montant (MAD)<input class="champ" id="t-montant" type="number" min="1" step="0.01" value="250"></label>
          <label>&nbsp;<button class="btn primaire" type="submit">Valider l'opération</button></label>
        </form>
        <p class="note">Règles de la plateforme : plafond de 5 000 MAD par opération, paiements suspendus pour un wallet mis en revue par l'équipe conformité.</p></div>
      <div class="carte"><div class="carte-tete"><div><h2>Suivi de l'opération</h2><small>chaque étape s'affiche quand l'événement revient du topic Kafka</small></div></div><div id="t-suivi"><div class="vide">Aucune opération saisie.</div></div></div>
    </div>`;
  $("#s-taux").oninput = (e) => ($("#s-taux-val").textContent = e.target.value);
  $("#s-start").onclick = async () => { await post("/api/simulation", { action: "start", taux: +$("#s-taux").value }); toast("Trafic automatique démarré"); etatSim(); };
  $("#s-stop").onclick = async () => { await post("/api/simulation", { action: "stop" }); toast("Trafic automatique arrêté"); etatSim(); };
  $$("[data-sc]").forEach((b) => (b.onclick = async () => {
    const r = await post("/api/injecter", { scenario: b.dataset.sc });
    if (r.erreur) return toast(r.erreur, true);
    toast(`<b>${NOMS[b.dataset.sc]}</b> : ${r.transactions} transactions publiées. L'alerte va apparaître dans le <a href="#/fraude" style="color:#f2a93b">centre d'alertes</a>.`, true);
  }));
  const basculer = () => { $$("#t-type button").forEach((b) => b.classList.toggle("actif", b.dataset.t === terminal.type));
    $$(".p2m").forEach((x) => (x.hidden = terminal.type !== "P2M")); $$(".p2p").forEach((x) => (x.hidden = terminal.type !== "P2P")); };
  $$("#t-type button").forEach((b) => (b.onclick = () => { terminal.type = b.dataset.t; basculer(); }));
  basculer();
  const remplir = () => { $("#t-marchand").innerHTML = marchands.filter((m) => m.city === $("#t-ville").value).map((m) => `<option value="${m.merchant_id}">${esc(m.name)} · ${m.category}</option>`).join(""); };
  get("/api/marchands").then((d) => { marchands = d.marchands; const v = [...new Set(marchands.map((m) => m.city))].sort();
    $("#t-ville").innerHTML = v.map((x) => `<option ${x === terminal.ville ? "selected" : ""}>${x}</option>`).join(""); remplir(); });
  $("#t-ville").onchange = () => { terminal.ville = $("#t-ville").value; remplir(); };
  $("#t-form").onsubmit = async (e) => {
    e.preventDefault();
    const corps = { type: terminal.type, payeur: $("#t-payeur").value, marchand: $("#t-marchand").value, destinataire: $("#t-dest").value, montant: +$("#t-montant").value, canal: $("#t-canal").value };
    const r = await post("/api/payer", corps);
    if (r.erreur) return toast(r.erreur, true);
    suivreOperation(r, corps.montant);
  };
  async function etatSim() {
    const s = await get("/api/etat");
    $("#s-etat").innerHTML = s.simulation ? `<span class="badge COMPLETED">actif · ${s.taux} évt/s</span>` : `<span class="badge INITIATED">arrêté</span>`;
    $("#s-info").textContent = s.simulation ? `En cours depuis ${ilya(s.lancement).replace("il y a ", "")}.` : "Le topic ne reçoit que les opérations saisies ici et les scénarios injectés.";
    if (s.simulation) { $("#s-taux").value = s.taux; $("#s-taux-val").textContent = s.taux; }
    const j = await get("/api/journal");
    $("#s-journal").innerHTML = j.length ? j.map((x) => `<li class="${x.niveau}"><time>${heure(x.t)}</time><span>${esc(x.texte)}</span></li>`).join("") : `<li><time></time><span class="faible">Aucune action pour l'instant.</span></li>`;
  }
  boucle(etatSim, 2500);
}
function suivreOperation(r, montant) {
  let n = 0;
  const dessiner = async () => {
    const f = await get("/api/tx?id=" + encodeURIComponent(r.tx_id));
    const vus = Object.fromEntries((f.statuts || []).map((s) => [s.statut, s]));
    $("#t-suivi").innerHTML = `<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:14px"><div><div style="font-size:26px;font-weight:700">${mad(montant)}</div>
        <div class="faible">${esc(r.libelle)} · <span class="lien mono" data-tx="${r.tx_id}">${r.tx_id}</span></div></div>${f.statut ? badge(f.statut) : ""}</div>
      <ul class="chrono">${r.attendu.map((s) => { const v = vus[s]; return `<li class="${v ? (s === "REJECTED" ? "rejet" : "fait") : "attente"}"><b>${STATUTS[s]}</b><small>${v ? `reçu à ${heure(v.t)} · partition ${v.partition}, offset ${fmt(v.offset)}` : "en attente de l'événement…"}</small></li>`; }).join("")}</ul>
      ${r.motif ? `<p class="note" style="color:var(--crit)">Motif du refus : ${esc(r.motif)}</p>` : ""}`;
    if ((f.statuts || []).length >= r.attendu.length || ++n > 25) clearInterval(t);
  };
  const t = setInterval(dessiner, 600); minuteries.push(t); dessiner();
}

demarrer();
