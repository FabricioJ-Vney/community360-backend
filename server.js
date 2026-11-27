import fs from "node:fs";
import path from "node:path";
import http from "node:http";
import express from "express";
import cors from "cors";
import dotenv from "dotenv";
import bcrypt from "bcryptjs";
import jwt from "jsonwebtoken";
import { Server as SocketIOServer } from "socket.io";
import { createClient } from "@libsql/client";
import admin from "firebase-admin";

dotenv.config();

// ============================================================================
// 1. VALIDACIÓN DE VARIABLES DE ENTORNO Y CONEXIONES (TURSO + FIRESTORE)
// ============================================================================
const PORT = process.env.PORT || 3000;
const JWT_SECRET = process.env.JWT_SECRET || "community360-jwt-dev-secret";

if (!process.env.TURSO_DATABASE_URL || !process.env.TURSO_AUTH_TOKEN) {
  console.error("ERROR: Faltan TURSO_DATABASE_URL o TURSO_AUTH_TOKEN en las variables de entorno.");
  process.exit(1);
}

const turso = createClient({
  url: process.env.TURSO_DATABASE_URL,
  authToken: process.env.TURSO_AUTH_TOKEN,
});

let serviceAccount;
if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  try {
    serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
  } catch (err) {
    console.error("ERROR: FIREBASE_SERVICE_ACCOUNT_JSON no contiene un JSON válido:", err.message);
    process.exit(1);
  }
} else {
  const keyPath = path.resolve(process.env.FIREBASE_KEY_PATH || "./firebase-key.json");
  if (!fs.existsSync(keyPath)) {
    console.error("ERROR: No se encontró FIREBASE_SERVICE_ACCOUNT_JSON ni el archivo local:", keyPath);
    process.exit(1);
  }
  serviceAccount = JSON.parse(fs.readFileSync(keyPath, "utf8"));
}

if (!admin.apps.length) {
  admin.initializeApp({
    credential: admin.credential.cert(serviceAccount),
  });
}
const firestore = admin.firestore();

// ============================================================================
// 2. CONFIGURACIÓN EXPRESS + HTTP + SOCKET.IO CON HANDSHAKE JWT
// ============================================================================
const app = express();
const server = http.createServer(app);
const io = new SocketIOServer(server, {
  cors: { origin: "*", methods: ["GET", "POST", "PUT", "DELETE"] },
});

app.use(cors());
app.use(express.json({ limit: "1mb" }));
app.use(express.static(path.resolve("./public")));

// Middleware de autenticación JWT para WebSockets (Fase 3 / Fase 5)
io.use((socket, next) => {
  const authHeader = socket.handshake.headers?.authorization;
  const token =
    socket.handshake.auth?.token ||
    (authHeader && authHeader.startsWith("Bearer ") ? authHeader.slice(7) : null);

  if (!token) {
    return next(new Error("NO_AUTORIZADO: Se requiere token JWT en socket.handshake.auth.token."));
  }

  try {
    const decoded = jwt.verify(token, JWT_SECRET);
    socket.usuario = decoded;
    return next();
  } catch (_err) {
    return next(new Error("NO_AUTORIZADO: Token JWT inválido o expirado."));
  }
});

io.on("connection", (socket) => {
  console.log(`[WebSocket] Conectado: ${socket.id} (${socket.usuario?.correo || "autenticado"})`);
  socket.on("disconnect", () => {
    console.log(`[WebSocket] Desconectado: ${socket.id}`);
  });
});

// Middleware de autenticación JWT para endpoints REST (Fase 3)
function verificarToken(req, res, next) {
  const authHeader = req.headers.authorization || "";
  if (!authHeader.startsWith("Bearer ")) {
    return res.status(401).json({
      error: "No autorizado. Incluya el encabezado Authorization: Bearer <token>.",
    });
  }

  const token = authHeader.slice(7).trim();
  try {
    const decoded = jwt.verify(token, JWT_SECRET);
    req.usuario = decoded;
    return next();
  } catch (_err) {
    return res.status(401).json({ error: "Token JWT inválido o expirado." });
  }
}

// ============================================================================
// 3. INICIALIZADOR SEGURO DE CUENTAS (DOCENTE OBLIGATORIO + ANALISTA PRUEBA)
// ============================================================================
async function asegurarCuentasIniciales() {
  const cuentasBase = [
    {
      nombre_completo: "Lizandro Reyes",
      correo: "lizandro.reyes@utmetropolitana.edu.mx",
      password_plana: "lizandr0_reye$",
      rol: "admin",
    },
    {
      nombre_completo: "Fabricio Chable",
      correo: "analista@community360.local",
      password_plana: "Analista360!",
      rol: "analista",
    },
  ];

  for (const c of cuentasBase) {
    const existing = await turso.execute({
      sql: "SELECT id_cuenta, password_hash, rol, activo FROM cuentas_acceso WHERE LOWER(correo) = ? LIMIT 1",
      args: [c.correo.toLowerCase()],
    });

    if (existing.rows.length === 0) {
      const hash = await bcrypt.hash(c.password_plana, 10);
      await turso.execute({
        sql: `INSERT INTO cuentas_acceso (nombre_completo, correo, password_hash, rol, activo)
              VALUES (?, ?, ?, ?, 1)`,
        args: [c.nombre_completo, c.correo, hash, c.rol],
      });
      console.log(`[Auth Init] Cuenta asegurada en Turso: ${c.correo} (${c.rol})`);
    } else {
      const row = existing.rows[0];
      const coincide = await bcrypt.compare(c.password_plana, row.password_hash);
      if (!coincide || Number(row.activo) !== 1 || row.rol !== c.rol) {
        const hash = await bcrypt.hash(c.password_plana, 10);
        await turso.execute({
          sql: `UPDATE cuentas_acceso
                SET nombre_completo = ?, password_hash = ?, rol = ?, activo = 1
                WHERE id_cuenta = ?`,
          args: [c.nombre_completo, hash, c.rol, row.id_cuenta],
        });
        console.log(`[Auth Init] Credenciales sincronizadas para: ${c.correo}`);
      }
    }
  }
}

// ============================================================================
// 4. FUNCIONES AUXILIARES DE DOMINIO, CATÁLOGOS Y KPIs
// ============================================================================
const TIPOS_VALIDOS = new Set([
  "mensaje",
  "comentario",
  "reaccion",
  "respuesta_encuesta",
  "rsvp_evento",
]);

const DISPOSITIVOS_CANONICOS = {
  android: "Android",
  ios: "iOS",
  web: "Web",
  escritorio: "Escritorio",
};

function validarDominioInteraccion(payload, esParcial = false) {
  const { tipo, dispositivo, sentimiento, reacciones_recibidas } = payload;

  let tipoNormalizado;
  if (!esParcial || tipo !== undefined) {
    tipoNormalizado = String(tipo ?? "").trim().toLowerCase();
    if (!TIPOS_VALIDOS.has(tipoNormalizado)) {
      return {
        error:
          "Valor de 'tipo' fuera de dominio. Permitidos: mensaje, comentario, reaccion, respuesta_encuesta, rsvp_evento.",
      };
    }
  }

  let dispositivoNormalizado;
  if (!esParcial || dispositivo !== undefined) {
    const key = String(dispositivo ?? "").trim().toLowerCase();
    dispositivoNormalizado = DISPOSITIVOS_CANONICOS[key];
    if (!dispositivoNormalizado) {
      return {
        error: "Valor de 'dispositivo' fuera de dominio. Permitidos: Android, iOS, Web, Escritorio.",
      };
    }
  }

  let sentimientoNormalizado;
  if (!esParcial || sentimiento !== undefined) {
    if (sentimiento === null || sentimiento === "" || typeof sentimiento === "boolean") {
      return { error: "El campo 'sentimiento' debe ser numérico en el rango [-1.0, 1.0]." };
    }
    const num = Number(sentimiento);
    if (Number.isNaN(num) || num < -1.0 || num > 1.0) {
      return {
        error: "El campo 'sentimiento' está fuera de rango. Debe encontrarse entre -1.0 y 1.0.",
      };
    }
    sentimientoNormalizado = Number(num.toFixed(3));
  }

  let reaccionesNormalizadas;
  if (!esParcial || reacciones_recibidas !== undefined) {
    const rawReac = reacciones_recibidas ?? 0;
    const numReac = Number(rawReac);
    if (Number.isNaN(numReac) || !Number.isInteger(numReac) || numReac < 0) {
      return {
        error: "El campo 'reacciones_recibidas' debe ser un número entero mayor o igual a 0.",
      };
    }
    reaccionesNormalizadas = numReac;
  }

  return {
    ok: true,
    tipo: tipoNormalizado,
    dispositivo: dispositivoNormalizado,
    sentimiento: sentimientoNormalizado,
    reacciones_recibidas: reaccionesNormalizadas,
  };
}

async function getOrCreateCatalogId(table, idCol, nombre) {
  const clean = String(nombre || "").trim();
  if (!clean) return null;
  const existing = await turso.execute({
    sql: `SELECT ${idCol} AS id FROM ${table} WHERE nombre = ? LIMIT 1`,
    args: [clean],
  });
  if (existing.rows.length > 0) {
    return Number(existing.rows[0].id);
  }
  const inserted = await turso.execute({
    sql: `INSERT INTO ${table} (nombre) VALUES (?) RETURNING ${idCol} AS id`,
    args: [clean],
  });
  return Number(inserted.rows[0].id);
}

async function getOrCreateUbicacion(pais, estado, ciudad) {
  const p = pais ? String(pais).trim() : "";
  const e = estado ? String(estado).trim() : "";
  const c = ciudad ? String(ciudad).trim() : "";
  if (!p || !e || !c) return null;

  const existing = await turso.execute({
    sql: "SELECT id_ubicacion FROM ubicaciones WHERE pais = ? AND estado = ? AND ciudad = ? LIMIT 1",
    args: [p, e, c],
  });
  if (existing.rows.length > 0) {
    return Number(existing.rows[0].id_ubicacion);
  }
  const inserted = await turso.execute({
    sql: "INSERT INTO ubicaciones (pais, estado, ciudad, zona_horaria) VALUES (?, ?, ?, ?) RETURNING id_ubicacion",
    args: [p, e, c, "America/Mexico_City"],
  });
  return Number(inserted.rows[0].id_ubicacion);
}

function normalizeEtiquetas(etiquetas) {
  if (!etiquetas) return [];
  if (Array.isArray(etiquetas)) {
    return [...new Set(etiquetas.map((e) => String(e).trim().toLowerCase()).filter(Boolean))];
  }
  return [
    ...new Set(
      String(etiquetas)
        .split("|")
        .map((e) => e.trim().toLowerCase())
        .filter(Boolean)
    ),
  ];
}

async function getUltimasInteracciones(limit = 15) {
  const result = await turso.execute({
    sql: `SELECT i.id_interaccion, i.id_usuario, i.timestamp_utc, p.nombre AS canal,
                 t.nombre AS tema, i.tipo, i.texto, i.sentimiento, i.idioma,
                 ub.pais, ub.estado, ub.ciudad, i.dispositivo, i.longitud_texto,
                 i.reacciones_recibidas, i.actualizado_en,
                 u.consentimiento_datos,
                 GROUP_CONCAT(e.nombre, '|') AS etiquetas
          FROM interacciones i
          JOIN plataformas p ON i.id_canal = p.id_plataforma
          JOIN temas t ON i.id_tema = t.id_tema
          JOIN usuarios u ON i.id_usuario = u.id_usuario
          LEFT JOIN ubicaciones ub ON i.id_ubicacion = ub.id_ubicacion
          LEFT JOIN interaccion_etiquetas ie ON i.id_interaccion = ie.id_interaccion
          LEFT JOIN etiquetas e ON ie.id_etiqueta = e.id_etiqueta
          GROUP BY i.id_interaccion
          ORDER BY i.timestamp_utc DESC
          LIMIT ?`,
    args: [limit],
  });

  return result.rows.map((r) => ({
    id_interaccion: r.id_interaccion,
    id_usuario: r.id_usuario,
    timestamp_utc: r.timestamp_utc,
    canal: r.canal,
    tema: r.tema,
    tipo: r.tipo,
    texto: r.texto,
    sentimiento: Number(r.sentimiento),
    idioma: r.idioma,
    pais: r.pais,
    estado: r.estado,
    ciudad: r.ciudad,
    dispositivo: r.dispositivo,
    longitud_texto: Number(r.longitud_texto),
    reacciones_recibidas: Number(r.reacciones_recibidas),
    actualizado_en: r.actualizado_en,
    privacidad_sanitizada: Number(r.consentimiento_datos) === 0,
    etiquetas: r.etiquetas ? String(r.etiquetas).split("|") : [],
  }));
}

async function getDashboardResumen() {
  const [
    usuariosStats,
    estatusRows,
    interTotal,
    canalRows,
    temaRows,
    cuarentenaCountSnap,
  ] = await Promise.all([
    turso.execute(
      "SELECT COUNT(*) AS total, ROUND(AVG(sentimiento_promedio), 3) AS sentimiento_promedio FROM usuarios"
    ),
    turso.execute("SELECT estatus, COUNT(*) AS total FROM usuarios GROUP BY estatus"),
    turso.execute(
      "SELECT COUNT(*) AS total, ROUND(COALESCE(AVG(sentimiento), 0), 3) AS sentimiento_interacciones FROM interacciones"
    ),
    turso.execute(
      `SELECT p.nombre AS canal, COUNT(*) AS total
       FROM interacciones i
       JOIN plataformas p ON i.id_canal = p.id_plataforma
       GROUP BY p.nombre
       ORDER BY total DESC`
    ),
    turso.execute(
      `SELECT t.nombre AS tema, COUNT(*) AS total
       FROM interacciones i
       JOIN temas t ON i.id_tema = t.id_tema
       GROUP BY t.nombre
       ORDER BY total DESC`
    ),
    firestore.collection("cuarentena_interacciones").count().get(),
  ]);

  const porEstatus = { activo: 0, en_riesgo: 0, inactivo: 0 };
  for (const row of estatusRows.rows) {
    porEstatus[row.estatus] = Number(row.total);
  }

  return {
    usuarios: {
      total: Number(usuariosStats.rows[0]?.total || 0),
      sentimiento_promedio: Number(usuariosStats.rows[0]?.sentimiento_promedio || 0),
      por_estatus: porEstatus,
    },
    interacciones: {
      validas_sql: Number(interTotal.rows[0]?.total || 0),
      sentimiento_promedio: Number(interTotal.rows[0]?.sentimiento_interacciones || 0),
      cuarentena_nosql: Number(cuarentenaCountSnap.data().count || 0),
      por_canal: canalRows.rows.map((r) => ({ canal: r.canal, total: Number(r.total) })),
      por_tema: temaRows.rows.map((r) => ({ tema: r.tema, total: Number(r.total) })),
    },
    actualizado_en: new Date().toISOString(),
  };
}

// Estructura exacta del subdocumento snapshot_kpis definida en Fase 1 (pág. 12)
function construirSnapshotKpis(resumen) {
  return {
    total_interacciones_validas: resumen.interacciones.validas_sql,
    sentimiento_promedio_global: resumen.interacciones.sentimiento_promedio,
    usuarios_en_riesgo: resumen.usuarios.por_estatus.en_riesgo || 0,
  };
}

// ============================================================================
// 5. ENDPOINTS PÚBLICOS: SALUD Y LOGIN (2 ENDPOINTS)
// ============================================================================
app.get("/api/health", async (_req, res) => {
  try {
    await turso.execute("SELECT 1");
    await firestore.collection("bitacora_etl").limit(1).get();
    res.json({
      status: "ok",
      service: "community360-backend",
      turso: "connected",
      firestore: "connected",
      timestamp: new Date().toISOString(),
    });
  } catch (err) {
    res.status(500).json({ status: "error", error: err.message });
  }
});

app.post("/api/auth/login", async (req, res) => {
  try {
    const identificador = String(
      req.body?.usuario || req.body?.correo || req.body?.identificador || ""
    )
      .trim()
      .toLowerCase();
    const password = String(req.body?.password || "");

    if (!identificador || !password) {
      return res.status(400).json({
        error: "Debe proporcionar usuario (o correo) y contraseña.",
      });
    }

    // Soporta login tanto por correo completo como por usuario (prefijo del @ o nombre.apellido)
    const result = await turso.execute({
      sql: `SELECT id_cuenta, nombre_completo, correo, password_hash, rol, activo
            FROM cuentas_acceso
            WHERE LOWER(correo) = ?
               OR LOWER(SUBSTR(correo, 1, INSTR(correo, '@') - 1)) = ?
               OR LOWER(REPLACE(nombre_completo, ' ', '.')) = ?
            LIMIT 1`,
      args: [identificador, identificador, identificador],
    });

    if (result.rows.length === 0) {
      return res.status(401).json({ error: "Credenciales inválidas." });
    }

    const cuenta = result.rows[0];
    if (Number(cuenta.activo) !== 1) {
      return res.status(403).json({ error: "La cuenta se encuentra deshabilitada." });
    }

    const valid = await bcrypt.compare(password, cuenta.password_hash);
    if (!valid) {
      return res.status(401).json({ error: "Credenciales inválidas." });
    }

    await turso.execute({
      sql: "UPDATE cuentas_acceso SET ultimo_acceso = CURRENT_TIMESTAMP WHERE id_cuenta = ?",
      args: [cuenta.id_cuenta],
    });

    const usuarioCorto = String(cuenta.correo).split("@")[0];
    const userPayload = {
      id_cuenta: Number(cuenta.id_cuenta),
      usuario: usuarioCorto,
      nombre_completo: cuenta.nombre_completo,
      correo: cuenta.correo,
      rol: cuenta.rol,
    };

    const token = jwt.sign(userPayload, JWT_SECRET, { expiresIn: "8h" });

    res.json({
      token,
      usuario: userPayload,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================================
// 6. ENDPOINTS PROTEGIDOS CON JWT: SESIÓN, DASHBOARD Y AUDITORÍA (5 ENDPOINTS)
// ============================================================================
app.get("/api/auth/perfil", verificarToken, async (req, res) => {
  try {
    const result = await turso.execute({
      sql: `SELECT id_cuenta, nombre_completo, correo, rol, activo, ultimo_acceso
            FROM cuentas_acceso
            WHERE id_cuenta = ? LIMIT 1`,
      args: [req.usuario.id_cuenta],
    });

    if (result.rows.length === 0 || Number(result.rows[0].activo) !== 1) {
      return res.status(401).json({ error: "Sesión inválida o cuenta inactiva." });
    }

    const row = result.rows[0];
    res.json({
      usuario: {
        id_cuenta: Number(row.id_cuenta),
        usuario: String(row.correo).split("@")[0],
        nombre_completo: row.nombre_completo,
        correo: row.correo,
        rol: row.rol,
        ultimo_acceso: row.ultimo_acceso,
      },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/dashboard/resumen", verificarToken, async (_req, res) => {
  try {
    const resumen = await getDashboardResumen();
    res.json(resumen);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/dashboard/mapa-calor", verificarToken, async (_req, res) => {
  try {
    const result = await turso.execute(
      `SELECT u.id_usuario, u.alias, u.latitud, u.longitud, u.estatus, u.sentimiento_promedio,
              ub.pais, ub.estado, ub.ciudad
       FROM usuarios u
       LEFT JOIN ubicaciones ub ON u.id_ubicacion = ub.id_ubicacion
       WHERE u.consentimiento_datos = 1
         AND u.latitud IS NOT NULL
         AND u.longitud IS NOT NULL`
    );

    const puntos = result.rows.map((r) => ({
      id_usuario: r.id_usuario,
      alias: r.alias,
      latitud: Number(r.latitud),
      longitud: Number(r.longitud),
      estatus: r.estatus,
      sentimiento_promedio: Number(r.sentimiento_promedio),
      pais: r.pais,
      estado: r.estado,
      ciudad: r.ciudad,
    }));

    res.json({ total: puntos.length, puntos });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/auditoria/cuarentena", verificarToken, async (req, res) => {
  try {
    const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 50));
    const snap = await firestore
      .collection("cuarentena_interacciones")
      .orderBy("fecha_registro", "desc")
      .limit(limit)
      .get();

    const registros = snap.docs.map((doc) => ({ id: doc.id, ...doc.data() }));
    res.json({ total: registros.length, registros });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/auditoria/eventos", verificarToken, async (req, res) => {
  try {
    const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 50));
    const snap = await firestore
      .collection("eventos_tiempo_real")
      .orderBy("timestamp_evento", "desc")
      .limit(limit)
      .get();

    const eventos = snap.docs.map((doc) => ({ id: doc.id, ...doc.data() }));
    res.json({ total: eventos.length, eventos });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================================
// 7. CRUD PROTEGIDO DE INTERACCIONES EN TIEMPO REAL (4 ENDPOINTS)
// ============================================================================
app.get("/api/interacciones", verificarToken, async (req, res) => {
  try {
    const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 20));
    const interacciones = await getUltimasInteracciones(limit);
    res.json({ total: interacciones.length, interacciones });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post("/api/interacciones", verificarToken, async (req, res) => {
  try {
    const {
      id_interaccion: rawId,
      id_usuario,
      canal,
      tema,
      tipo: rawTipo = "mensaje",
      texto: rawTexto = null,
      sentimiento: rawSentimiento = 0,
      idioma = "es",
      pais = null,
      estado = null,
      ciudad = null,
      dispositivo: rawDispositivo = "Web",
      reacciones_recibidas: rawReacciones = 0,
      etiquetas: rawEtiquetas = [],
    } = req.body || {};

    if (!id_usuario || !String(id_usuario).trim() || !canal || !String(canal).trim() || !tema || !String(tema).trim()) {
      return res.status(400).json({
        error: "Los campos 'id_usuario', 'canal' y 'tema' son obligatorios.",
      });
    }

    const id_interaccion = rawId
      ? String(rawId).trim()
      : `I${Date.now().toString().slice(-7)}`;

    if (id_interaccion.length > 12) {
      return res.status(400).json({
        error: "El campo 'id_interaccion' no puede exceder 12 caracteres (VARCHAR(12)).",
      });
    }

    // Validación estricta previa de dominio (400 Bad Request)
    const validacion = validarDominioInteraccion(
      {
        tipo: rawTipo,
        dispositivo: rawDispositivo,
        sentimiento: rawSentimiento,
        reacciones_recibidas: rawReacciones,
      },
      false
    );
    if (validacion.error) {
      return res.status(400).json({ error: validacion.error });
    }

    const { tipo, dispositivo, sentimiento, reacciones_recibidas } = validacion;
    const cleanUserId = String(id_usuario).trim();
    const cleanCanal = String(canal).trim();
    const cleanTema = String(tema).trim().toLowerCase();
    const etiquetasList = normalizeEtiquetas(rawEtiquetas);

    // Verificar si id_interaccion ya existe en SQL (409 Conflict)
    const dupRes = await turso.execute({
      sql: "SELECT id_interaccion FROM interacciones WHERE id_interaccion = ? LIMIT 1",
      args: [id_interaccion],
    });
    if (dupRes.rows.length > 0) {
      return res.status(409).json({
        error: `Conflicto: El identificador '${id_interaccion}' ya existe en la tabla interacciones.`,
      });
    }

    // Verificar existencia del usuario en Turso
    const userRes = await turso.execute({
      sql: "SELECT id_usuario, consentimiento_datos FROM usuarios WHERE id_usuario = ? LIMIT 1",
      args: [cleanUserId],
    });

    // CASO A: Usuario huérfano -> Cuarentena NoSQL en Firestore (HTTP 202 Accepted)
    if (userRes.rows.length === 0) {
      const motivosRechazo = ["REFERENCIA_USUARIO_INEXISTENTE"];
      const quarantineDoc = {
        id_interaccion,
        id_usuario_reportado: cleanUserId,
        origen: "api_rest_postman",
        lote_etl_id: null,
        estado_revision: "pendiente",
        motivos_rechazo: motivosRechazo,
        etiquetas_detectadas: etiquetasList,
        payload_original: {
          timestamp: new Date().toISOString(),
          canal: cleanCanal,
          tipo,
          texto: rawTexto,
          tema: cleanTema,
          sentimiento,
          idioma: String(idioma || "es").trim().toLowerCase(),
          pais,
          estado,
          ciudad,
          dispositivo,
          longitud_texto: rawTexto ? String(rawTexto).length : 0,
          reacciones_recibidas,
          etiquetas_raw: Array.isArray(rawEtiquetas) ? rawEtiquetas.join("|") : String(rawEtiquetas || ""),
        },
        fecha_registro: new Date().toISOString(),
      };

      await firestore
        .collection("cuarentena_interacciones")
        .doc(id_interaccion)
        .set(quarantineDoc);

      const resumen = await getDashboardResumen();
      io.emit("cuarentena:nueva", {
        tipo_evento: "CUARENTENA",
        registro: quarantineDoc,
        resumen,
      });

      return res.status(202).json({
        estado: "cuarentena",
        mensaje: `El usuario '${cleanUserId}' no existe en el padrón SQL. Registro aislado en cuarentena_interacciones (Firestore).`,
        registro: quarantineDoc,
        resumen,
      });
    }

    // CASO B: Usuario válido -> Privacidad geográfica + SQL + eventos_tiempo_real (Fase 1) + WebSocket
    const usuario = userRes.rows[0];
    const tieneConsentimiento = Number(usuario.consentimiento_datos) === 1;
    const privacidad_sanitizada = !tieneConsentimiento;

    const id_ubicacion = tieneConsentimiento
      ? await getOrCreateUbicacion(pais, estado, ciudad)
      : null;

    let texto = rawTexto !== null && rawTexto !== undefined && String(rawTexto).trim() !== ""
      ? String(rawTexto).trim()
      : null;
    let longitud_texto = texto ? texto.length : 0;
    if (tipo === "reaccion" || texto === null) {
      texto = null;
      longitud_texto = 0;
    }

    const id_canal = await getOrCreateCatalogId("plataformas", "id_plataforma", cleanCanal);
    const id_tema = await getOrCreateCatalogId("temas", "id_tema", cleanTema);
    const timestamp_utc = new Date().toISOString();
    const idiomaClean = String(idioma || "es").trim().toLowerCase().slice(0, 5);

    await turso.execute({
      sql: `INSERT INTO interacciones (
              id_interaccion, id_usuario, timestamp_utc, id_canal, id_tema, tipo, texto,
              sentimiento, idioma, id_ubicacion, dispositivo, longitud_texto, reacciones_recibidas
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        id_interaccion,
        cleanUserId,
        timestamp_utc,
        id_canal,
        id_tema,
        tipo,
        texto,
        sentimiento,
        idiomaClean,
        id_ubicacion,
        dispositivo,
        longitud_texto,
        reacciones_recibidas,
      ],
    });

    for (const tag of etiquetasList) {
      const id_etiqueta = await getOrCreateCatalogId("etiquetas", "id_etiqueta", tag);
      await turso.execute({
        sql: "INSERT OR IGNORE INTO interaccion_etiquetas (id_interaccion, id_etiqueta) VALUES (?, ?)",
        args: [id_interaccion, id_etiqueta],
      });
    }

    const [resumen, ultimas_interacciones] = await Promise.all([
      getDashboardResumen(),
      getUltimasInteracciones(15),
    ]);

    const timestamp_evento = new Date().toISOString();
    // Documento alineado 100% con Diccionario de Datos de Fase 1 (págs. 12, 21 y 22)
    const eventoDoc = {
      tipo_operacion: "POST",
      id_interaccion,
      id_usuario: cleanUserId,
      ejecutado_por_cuenta: Number(req.usuario.id_cuenta),
      codigo_http_respuesta: 201,
      privacidad_sanitizada,
      emitido_websocket: true,
      cambios: {
        canal: cleanCanal,
        tipo,
        tema: cleanTema,
        texto,
        sentimiento,
        dispositivo,
        longitud_texto,
        reacciones_recibidas,
        etiquetas: etiquetasList,
      },
      snapshot_kpis: construirSnapshotKpis(resumen),
      timestamp_evento,
    };

    await firestore.collection("eventos_tiempo_real").add(eventoDoc);

    io.emit("interaccion:creada", {
      tipo_evento: "POST",
      evento: eventoDoc,
      interaccion: {
        id_interaccion,
        id_usuario: cleanUserId,
        timestamp_utc,
        canal: cleanCanal,
        tema: cleanTema,
        tipo,
        texto,
        sentimiento,
        privacidad_sanitizada,
        dispositivo,
        longitud_texto,
        reacciones_recibidas,
        etiquetas: etiquetasList,
      },
      resumen,
      ultimas_interacciones,
    });

    res.status(201).json({
      estado: "creada",
      id_interaccion,
      privacidad_sanitizada,
      auditoria: eventoDoc,
      resumen,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.put("/api/interacciones/:id", verificarToken, async (req, res) => {
  try {
    const id_interaccion = String(req.params.id).trim();

    // Validación parcial de dominio sobre los campos enviados (400 Bad Request)
    const validacion = validarDominioInteraccion(req.body || {}, true);
    if (validacion.error) {
      return res.status(400).json({ error: validacion.error });
    }

    const existingRes = await turso.execute({
      sql: "SELECT * FROM interacciones WHERE id_interaccion = ? LIMIT 1",
      args: [id_interaccion],
    });

    if (existingRes.rows.length === 0) {
      return res.status(404).json({ error: `Interacción '${id_interaccion}' no encontrada.` });
    }

    const actual = existingRes.rows[0];
    const tipo = validacion.tipo ?? actual.tipo;
    let texto =
      req.body?.texto !== undefined
        ? req.body.texto !== null && String(req.body.texto).trim() !== ""
          ? String(req.body.texto).trim()
          : null
        : actual.texto;
    let longitud_texto = texto ? texto.length : 0;

    if (tipo === "reaccion" || texto === null) {
      texto = null;
      longitud_texto = 0;
    }

    const sentimiento = validacion.sentimiento ?? Number(actual.sentimiento);
    const reacciones_recibidas =
      validacion.reacciones_recibidas ?? Number(actual.reacciones_recibidas);
    const dispositivo = validacion.dispositivo ?? actual.dispositivo;

    const id_canal = req.body?.canal
      ? await getOrCreateCatalogId("plataformas", "id_plataforma", req.body.canal)
      : Number(actual.id_canal);

    const id_tema = req.body?.tema
      ? await getOrCreateCatalogId("temas", "id_tema", String(req.body.tema).toLowerCase())
      : Number(actual.id_tema);

    await turso.execute({
      sql: `UPDATE interacciones
            SET id_canal = ?, id_tema = ?, tipo = ?, texto = ?, sentimiento = ?,
                dispositivo = ?, longitud_texto = ?, reacciones_recibidas = ?,
                actualizado_en = CURRENT_TIMESTAMP
            WHERE id_interaccion = ?`,
      args: [
        id_canal,
        id_tema,
        tipo,
        texto,
        sentimiento,
        dispositivo,
        longitud_texto,
        reacciones_recibidas,
        id_interaccion,
      ],
    });

    let etiquetasActualizadas;
    if (req.body?.etiquetas !== undefined) {
      etiquetasActualizadas = normalizeEtiquetas(req.body.etiquetas);
      await turso.execute({
        sql: "DELETE FROM interaccion_etiquetas WHERE id_interaccion = ?",
        args: [id_interaccion],
      });
      for (const tag of etiquetasActualizadas) {
        const id_etiqueta = await getOrCreateCatalogId("etiquetas", "id_etiqueta", tag);
        await turso.execute({
          sql: "INSERT OR IGNORE INTO interaccion_etiquetas (id_interaccion, id_etiqueta) VALUES (?, ?)",
          args: [id_interaccion, id_etiqueta],
        });
      }
    }

    const [resumen, ultimas_interacciones] = await Promise.all([
      getDashboardResumen(),
      getUltimasInteracciones(15),
    ]);

    const timestamp_evento = new Date().toISOString();
    const cambiosAplicados = {
      tipo,
      texto,
      sentimiento,
      dispositivo,
      longitud_texto,
      reacciones_recibidas,
      ...(req.body?.canal ? { canal: String(req.body.canal).trim() } : {}),
      ...(req.body?.tema ? { tema: String(req.body.tema).trim().toLowerCase() } : {}),
      ...(etiquetasActualizadas !== undefined ? { etiquetas: etiquetasActualizadas } : {}),
    };

    const eventoDoc = {
      tipo_operacion: "PUT",
      id_interaccion,
      id_usuario: actual.id_usuario,
      ejecutado_por_cuenta: Number(req.usuario.id_cuenta),
      codigo_http_respuesta: 200,
      privacidad_sanitizada: actual.id_ubicacion === null,
      emitido_websocket: true,
      cambios: cambiosAplicados,
      snapshot_kpis: construirSnapshotKpis(resumen),
      timestamp_evento,
    };

    await firestore.collection("eventos_tiempo_real").add(eventoDoc);

    io.emit("interaccion:actualizada", {
      tipo_evento: "PUT",
      evento: eventoDoc,
      id_interaccion,
      id_usuario: actual.id_usuario,
      tipo,
      texto,
      sentimiento,
      resumen,
      ultimas_interacciones,
    });

    res.status(200).json({
      estado: "actualizada",
      id_interaccion,
      auditoria: eventoDoc,
      resumen,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.delete("/api/interacciones/:id", verificarToken, async (req, res) => {
  try {
    const id_interaccion = String(req.params.id).trim();
    const existingRes = await turso.execute({
      sql: `SELECT id_interaccion, id_usuario, tipo, texto, sentimiento, id_ubicacion
            FROM interacciones
            WHERE id_interaccion = ? LIMIT 1`,
      args: [id_interaccion],
    });

    if (existingRes.rows.length === 0) {
      return res.status(404).json({ error: `Interacción '${id_interaccion}' no encontrada.` });
    }

    const actual = existingRes.rows[0];
    await turso.execute({
      sql: "DELETE FROM interacciones WHERE id_interaccion = ?",
      args: [id_interaccion],
    });

    const [resumen, ultimas_interacciones] = await Promise.all([
      getDashboardResumen(),
      getUltimasInteracciones(15),
    ]);

    const timestamp_evento = new Date().toISOString();
    const eventoDoc = {
      tipo_operacion: "DELETE",
      id_interaccion,
      id_usuario: actual.id_usuario,
      ejecutado_por_cuenta: Number(req.usuario.id_cuenta),
      codigo_http_respuesta: 200,
      privacidad_sanitizada: actual.id_ubicacion === null,
      emitido_websocket: true,
      cambios: {
        eliminado: true,
        registro_eliminado: {
          tipo: actual.tipo,
          texto: actual.texto,
          sentimiento: Number(actual.sentimiento),
        },
      },
      snapshot_kpis: construirSnapshotKpis(resumen),
      timestamp_evento,
    };

    await firestore.collection("eventos_tiempo_real").add(eventoDoc);

    io.emit("interaccion:eliminada", {
      tipo_evento: "DELETE",
      evento: eventoDoc,
      id_interaccion,
      id_usuario: actual.id_usuario,
      resumen,
      ultimas_interacciones,
    });

    res.status(200).json({
      estado: "eliminada",
      id_interaccion,
      auditoria: eventoDoc,
      resumen,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================================
// 8. ARRANQUE SEGURO DEL SERVIDOR
// ============================================================================
async function iniciarServidor() {
  try {
    await asegurarCuentasIniciales();
    server.listen(PORT, () => {
      console.log("=================================================================");
      console.log(`COMMUNITY 360 API + WebSockets escuchando en puerto ${PORT}`);
      console.log(`Dashboard protegido: http://localhost:${PORT}`);
      console.log("=================================================================");
    });
  } catch (err) {
    console.error("ERROR AL INICIAR EL SERVIDOR:", err);
    process.exit(1);
  }
}

iniciarServidor();
