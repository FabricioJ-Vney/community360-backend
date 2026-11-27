import fs from "node:fs";
import path from "node:path";
import { parse } from "csv-parse/sync";
import { createClient } from "@libsql/client";
import admin from "firebase-admin";
import dotenv from "dotenv";

dotenv.config();

// ============================================================================
// CONEXIÓN A BASES DE DATOS EN LA NUBE (TURSO SQL + FIRESTORE NOSQL)
// ============================================================================
if (!process.env.TURSO_DATABASE_URL || !process.env.TURSO_AUTH_TOKEN) {
  console.error("ERROR: Faltan TURSO_DATABASE_URL o TURSO_AUTH_TOKEN en el archivo .env");
  process.exit(1);
}

const keyPath = path.resolve(process.env.FIREBASE_KEY_PATH || "./firebase-key.json");
if (!fs.existsSync(keyPath)) {
  console.error("ERROR: No se encontró el archivo firebase-key.json en:", keyPath);
  process.exit(1);
}

const turso = createClient({
  url: process.env.TURSO_DATABASE_URL,
  authToken: process.env.TURSO_AUTH_TOKEN,
});

const serviceAccount = JSON.parse(fs.readFileSync(keyPath, "utf8"));
admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
});
const firestore = admin.firestore();

// ============================================================================
// FUNCIONES AUXILIARES DE LIMPIEZA Y VALIDACIÓN
// ============================================================================
function parseFechaDDMMYYYY(valor) {
  if (!valor) return null;
  const clean = String(valor).trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(clean)) return clean;
  const partes = clean.split("/");
  if (partes.length !== 3) return null;
  const [dd, mm, yyyy] = partes;
  const iso = `${yyyy.padStart(4, "0")}-${mm.padStart(2, "0")}-${dd.padStart(2, "0")}`;
  return Number.isNaN(Date.parse(iso)) ? null : iso;
}

function parseBool(valor) {
  const v = String(valor ?? "").trim().toLowerCase();
  return v === "si" || v === "sí" || v === "true" || v === "1" || v === "yes";
}

function escapeCsv(val) {
  if (val === null || val === undefined) return "";
  const str = String(val);
  if (str.includes(",") || str.includes('"') || str.includes("\n")) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

function writeCsv(filePath, rows) {
  if (!rows.length) return;
  const headers = Object.keys(rows[0]);
  const lines = [
    headers.join(","),
    ...rows.map((r) => headers.map((h) => escapeCsv(r[h])).join(",")),
  ];
  fs.writeFileSync(filePath, lines.join("\n"), "utf8");
}

// ============================================================================
// PIPELINE ETL PRINCIPAL (8 ETAPAS OBLIGATORIAS)
// ============================================================================
async function runETL() {
  const loteEtlId = `ETL-${new Date().toISOString().slice(0, 10)}-001`;
  console.log("=================================================================");
  console.log(`INICIANDO PROCESAMIENTO ETL - COMMUNITY 360 (${loteEtlId})`);
  console.log("=================================================================\n");

  const rawDir = path.resolve("./data/raw");
  const cleanDir = path.resolve("./data/clean");
  fs.mkdirSync(cleanDir, { recursive: true });

  const usuariosPath = path.join(rawDir, "comunidad_virtual_usuarios.csv");
  const interPathA = path.join(rawDir, "comunidad_virtual_1000_interacciones.csv");
  const interPathB = path.join(rawDir, "comunidad_virtual_interacciones_1000.csv");
  const interaccionesPath = fs.existsSync(interPathA) ? interPathA : interPathB;

  const usuariosRawText = fs.readFileSync(usuariosPath, "utf8");
  const interRawText = fs.readFileSync(interaccionesPath, "utf8");

  const rawUsuarios = parse(usuariosRawText, {
    columns: true,
    skip_empty_lines: true,
    trim: true,
    bom: true,
    delimiter: usuariosRawText.split("\n")[0].includes(";") ? ";" : ",",
  });
  const rawInteracciones = parse(interRawText, {
    columns: true,
    skip_empty_lines: true,
    trim: true,
    bom: true,
    delimiter: interRawText.split("\n")[0].includes(";") ? ";" : ",",
  });

  console.log(`[LECTURA] Usuarios leídos: ${rawUsuarios.length} | Interacciones leídas: ${rawInteracciones.length}`);

  // --------------------------------------------------------------------------
  // ETAPA 1: ELIMINACIÓN DE REGISTROS DUPLICADOS
  // --------------------------------------------------------------------------
  const seenUserIds = new Set();
  const seenAliases = new Set();
  const usuariosSinDuplicados = [];
  let dupUsuarios = 0;

  for (const row of rawUsuarios) {
    const id = row.id_usuario?.trim();
    const aliasKey = row.alias?.trim().toLowerCase();
    if (!id || seenUserIds.has(id) || seenAliases.has(aliasKey)) {
      dupUsuarios++;
      continue;
    }
    seenUserIds.add(id);
    seenAliases.add(aliasKey);
    usuariosSinDuplicados.push(row);
  }

  const seenInterIds = new Set();
  const interaccionesSinDuplicados = [];
  let dupInteracciones = 0;

  for (const row of rawInteracciones) {
    const id = row.id_interaccion?.trim();
    if (!id || seenInterIds.has(id)) {
      dupInteracciones++;
      continue;
    }
    seenInterIds.add(id);
    interaccionesSinDuplicados.push(row);
  }
  console.log(`[ETAPA 1] Duplicados eliminados -> Usuarios: ${dupUsuarios} | Interacciones: ${dupInteracciones}`);

  // --------------------------------------------------------------------------
  // ETAPAS 2, 3, 4 Y 6 SOBRE USUARIOS (Nulos, Estandarización, Tipos, Privacidad)
  // --------------------------------------------------------------------------
  const usuariosLimpios = [];
  let anonimizadosSinConsentimiento = 0;
  let conConsentimientoSinCoordenadas = 0;
  let aptosMapaCalor = 0;
  let ejemploAnonimizacion = null;

  for (const u of usuariosSinDuplicados) {
    const consentimiento = parseBool(u.consentimiento_datos);
    const fechaIngreso = parseFechaDDMMYYYY(u.fecha_ingreso);
    const ultimaActividad = parseFechaDDMMYYYY(u.ultima_actividad);

    let pais = u.pais ? u.pais.trim() : null;
    let estado = u.estado ? u.estado.trim() : null;
    let ciudad = u.ciudad ? u.ciudad.trim() : null;
    let zonaHoraria = u.zona_horaria ? u.zona_horaria.trim() : null;
    let latitud = u.latitud !== "" && u.latitud != null ? Number(Number(u.latitud).toFixed(6)) : null;
    let longitud = u.longitud !== "" && u.longitud != null ? Number(Number(u.longitud).toFixed(6)) : null;

    // Etapa 6: Eliminación estricta de datos geográficos si consentimiento_datos = false
    if (!consentimiento) {
      if (u.id_usuario === "U000004" || !ejemploAnonimizacion) {
        ejemploAnonimizacion = {
          id_usuario: u.id_usuario,
          alias: u.alias,
          consentimiento_datos: false,
          campos_eliminados: ["pais", "estado", "ciudad", "latitud", "longitud", "zona_horaria"],
          antes: { pais, estado, ciudad, zona_horaria: zonaHoraria },
          despues: { id_ubicacion: null, latitud: null, longitud: null },
        };
      }
      pais = null;
      estado = null;
      ciudad = null;
      zonaHoraria = null;
      latitud = null;
      longitud = null;
      anonimizadosSinConsentimiento++;
    } else if (latitud === null || longitud === null || Number.isNaN(latitud) || Number.isNaN(longitud)) {
      latitud = null;
      longitud = null;
      conConsentimientoSinCoordenadas++;
    } else {
      aptosMapaCalor++;
    }

    // Etapa 4: Validación estricta de tipos de datos
    usuariosLimpios.push({
      id_usuario: u.id_usuario.trim(),
      alias: u.alias.trim(),
      fecha_ingreso: fechaIngreso,
      pais,
      estado,
      ciudad,
      zona_horaria: zonaHoraria,
      latitud,
      longitud,
      rango_edad: u.rango_edad.trim(),
      especie_fursona: u.especie_fursona.trim(),
      interes_principal: u.interes_principal.trim(),
      plataforma_principal: u.plataforma_principal.trim(),
      es_artista: parseBool(u.es_artista),
      mensajes_30d: Math.max(0, parseInt(u.mensajes_30d, 10) || 0),
      reacciones_30d: Math.max(0, parseInt(u.reacciones_30d, 10) || 0),
      eventos_asistidos: Math.max(0, parseInt(u.eventos_asistidos, 10) || 0),
      comisiones_compradas: Math.max(0, parseInt(u.comisiones_compradas, 10) || 0),
      sentimiento_promedio: Number(Number(u.sentimiento_promedio).toFixed(3)),
      ultima_actividad: ultimaActividad,
      estatus: u.estatus.trim().toLowerCase(),
      consentimiento_datos: consentimiento,
    });
  }

  const mapaUsuariosValidos = new Map(usuariosLimpios.map((u) => [u.id_usuario, u]));
  console.log(`[ETAPA 6] Usuarios anonimizados por consentimiento negativo: ${anonimizadosSinConsentimiento} (Aptos mapa calor: ${aptosMapaCalor})`);

  // --------------------------------------------------------------------------
  // ETAPAS 2, 3, 4, 5 Y 6 SOBRE INTERACCIONES (Integridad referencial y cuarentena)
  // --------------------------------------------------------------------------
  const interaccionesValidas = [];
  const interaccionesCuarentena = [];
  let reaccionesLongitudCorregida = 0;
  let validasDeUsuariosSinConsentimiento = 0;

  for (const row of interaccionesSinDuplicados) {
    const motivosRechazo = [];
    const idInteraccion = row.id_interaccion.trim();
    const idUsuario = row.id_usuario.trim();
    const tipo = row.tipo.trim().toLowerCase();

    // Etapa 2: Normalización de texto vacío/nulo y longitud en reacciones
    let texto = row.texto && row.texto.trim() !== "" ? row.texto.trim() : null;
    let longitudTexto = parseInt(row.longitud_texto, 10) || 0;
    if (tipo === "reaccion" || texto === null) {
      if (longitudTexto > 0) {
        reaccionesLongitudCorregida++;
        motivosRechazo.push("LONGITUD_TEXTO_INCONSISTENTE_CON_TEXTO_NULO");
      }
      texto = null;
      longitudTexto = 0;
    }

    // Etapa 3: Separación de campo multivaluado etiquetas ("|")
    const etiquetasDetectadas = row.etiquetas && row.etiquetas.trim() !== ""
      ? [...new Set(row.etiquetas.split("|").map((e) => e.trim().toLowerCase()).filter(Boolean))]
      : [];

    // Etapa 3 y 4: Timestamp ISO UTC y validación numérica
    const dt = new Date(row.timestamp);
    const timestampUtc = Number.isNaN(dt.getTime()) ? null : dt.toISOString();
    const sentimiento = Number(Number(row.sentimiento).toFixed(3));
    const reaccionesRecibidas = Math.max(0, parseInt(row.reacciones_recibidas, 10) || 0);

    // Etapa 5: Verificación de integridad referencial con usuarios
    const usuarioAutor = mapaUsuariosValidos.get(idUsuario);
    if (!usuarioAutor) {
      motivosRechazo.unshift("REFERENCIA_USUARIO_INEXISTENTE");
      interaccionesCuarentena.push({
        id_interaccion: idInteraccion,
        id_usuario_reportado: idUsuario,
        origen: "etl_csv",
        lote_etl_id: loteEtlId,
        estado_revision: "pendiente",
        motivos_rechazo: motivosRechazo,
        etiquetas_detectadas: etiquetasDetectadas,
        payload_original: {
          timestamp: row.timestamp || null,
          canal: row.canal || null,
          tipo: row.tipo || null,
          texto: row.texto && row.texto.trim() !== "" ? row.texto.trim() : null,
          tema: row.tema || null,
          sentimiento,
          idioma: row.idioma || "es",
          pais: row.pais && row.pais.trim() !== "" ? row.pais.trim() : null,
          estado: row.estado && row.estado.trim() !== "" ? row.estado.trim() : null,
          ciudad: row.ciudad && row.ciudad.trim() !== "" ? row.ciudad.trim() : null,
          dispositivo: row.dispositivo || null,
          longitud_texto: parseInt(row.longitud_texto, 10) || 0,
          reacciones_recibidas: reaccionesRecibidas,
          etiquetas_raw: row.etiquetas || "",
        },
        fecha_registro: new Date().toISOString(),
      });
      continue;
    }

    // Etapa 6: Si el autor válido no dio consentimiento, purgar ubicación de la interacción
    let pais = row.pais && row.pais.trim() !== "" ? row.pais.trim() : null;
    let estado = row.estado && row.estado.trim() !== "" ? row.estado.trim() : null;
    let ciudad = row.ciudad && row.ciudad.trim() !== "" ? row.ciudad.trim() : null;

    if (!usuarioAutor.consentimiento_datos) {
      pais = null;
      estado = null;
      ciudad = null;
      validasDeUsuariosSinConsentimiento++;
    }

    interaccionesValidas.push({
      id_interaccion: idInteraccion,
      id_usuario: idUsuario,
      timestamp_utc: timestampUtc,
      canal: row.canal.trim(),
      tipo,
      texto,
      tema: row.tema.trim(),
      sentimiento,
      idioma: (row.idioma || "es").trim().toLowerCase(),
      pais,
      estado,
      ciudad,
      dispositivo: row.dispositivo.trim(),
      longitud_texto: longitudTexto,
      reacciones_recibidas: reaccionesRecibidas,
      etiquetas: etiquetasDetectadas.join("|"),
    });
  }

  console.log(`[ETAPAS 2-4] Reacciones con longitud normalizada a 0: ${reaccionesLongitudCorregida}`);
  console.log(`[ETAPA 5] Interacciones válidas (SQL): ${interaccionesValidas.length} | Huérfanas a cuarentena (NoSQL): ${interaccionesCuarentena.length}`);

  // --------------------------------------------------------------------------
  // ETAPA 7: GENERACIÓN DE ARCHIVOS DEPURADOS LOCALES
  // --------------------------------------------------------------------------
  const cleanUsuariosFile = path.join(cleanDir, "usuarios_depurados.csv");
  const cleanInteraccionesFile = path.join(cleanDir, "interacciones_depuradas.csv");
  const quarantineFile = path.join(cleanDir, "cuarentena_huerfanas.json");

  writeCsv(cleanUsuariosFile, usuariosLimpios);
  writeCsv(cleanInteraccionesFile, interaccionesValidas);
  fs.writeFileSync(quarantineFile, JSON.stringify(interaccionesCuarentena, null, 2), "utf8");

  console.log(`[ETAPA 7] Archivos exportados en /data/clean/:`);
  console.log(`          - usuarios_depurados.csv (${usuariosLimpios.length} registros)`);
  console.log(`          - interacciones_depuradas.csv (${interaccionesValidas.length} registros)`);
  console.log(`          - cuarentena_huerfanas.json (${interaccionesCuarentena.length} registros)`);

  // --------------------------------------------------------------------------
  // ETAPA 8A: CARGA NORMALIZADA EN TURSO (SQL — 10 TABLAS EN 3FN)
  // --------------------------------------------------------------------------
  console.log("\n[ETAPA 8A] Cargando catálogos y registros limpios en Turso (SQL)...");

  await turso.execute("PRAGMA foreign_keys = OFF");
  await turso.execute("DELETE FROM interaccion_etiquetas");
  await turso.execute("DELETE FROM interacciones");
  await turso.execute("DELETE FROM usuarios");
  await turso.execute("DELETE FROM etiquetas");
  await turso.execute("DELETE FROM temas");
  await turso.execute("DELETE FROM intereses");
  await turso.execute("DELETE FROM especies_fursona");
  await turso.execute("DELETE FROM plataformas");
  await turso.execute("DELETE FROM ubicaciones");
  await turso.execute("PRAGMA foreign_keys = ON");

  // 1. Poblar catálogos únicos
  const ubicacionesMap = new Map();
  for (const u of usuariosLimpios) {
    if (u.pais && u.estado && u.ciudad) {
      const key = `${u.pais}|${u.estado}|${u.ciudad}`;
      if (!ubicacionesMap.has(key)) {
        const res = await turso.execute({
          sql: "INSERT INTO ubicaciones (pais, estado, ciudad, zona_horaria) VALUES (?, ?, ?, ?) RETURNING id_ubicacion",
          args: [u.pais, u.estado, u.ciudad, u.zona_horaria],
        });
        ubicacionesMap.set(key, Number(res.rows[0].id_ubicacion));
      }
    }
  }

  const plataformasSet = new Set([
    ...usuariosLimpios.map((u) => u.plataforma_principal),
    ...interaccionesValidas.map((i) => i.canal),
  ]);
  const plataformasMap = new Map();
  for (const nombre of plataformasSet) {
    const res = await turso.execute({
      sql: "INSERT INTO plataformas (nombre) VALUES (?) RETURNING id_plataforma",
      args: [nombre],
    });
    plataformasMap.set(nombre, Number(res.rows[0].id_plataforma));
  }

  const especiesSet = new Set(usuariosLimpios.map((u) => u.especie_fursona));
  const especiesMap = new Map();
  for (const nombre of especiesSet) {
    const res = await turso.execute({
      sql: "INSERT INTO especies_fursona (nombre) VALUES (?) RETURNING id_especie",
      args: [nombre],
    });
    especiesMap.set(nombre, Number(res.rows[0].id_especie));
  }

  const interesesSet = new Set(usuariosLimpios.map((u) => u.interes_principal));
  const interesesMap = new Map();
  for (const nombre of interesesSet) {
    const res = await turso.execute({
      sql: "INSERT INTO intereses (nombre) VALUES (?) RETURNING id_interes",
      args: [nombre],
    });
    interesesMap.set(nombre, Number(res.rows[0].id_interes));
  }

  const temasSet = new Set(interaccionesValidas.map((i) => i.tema));
  const temasMap = new Map();
  for (const nombre of temasSet) {
    const res = await turso.execute({
      sql: "INSERT INTO temas (nombre) VALUES (?) RETURNING id_tema",
      args: [nombre],
    });
    temasMap.set(nombre, Number(res.rows[0].id_tema));
  }

  const etiquetasSet = new Set();
  for (const i of interaccionesValidas) {
    if (i.etiquetas) i.etiquetas.split("|").forEach((e) => etiquetasSet.add(e));
  }
  const etiquetasMap = new Map();
  for (const nombre of etiquetasSet) {
    const res = await turso.execute({
      sql: "INSERT INTO etiquetas (nombre) VALUES (?) RETURNING id_etiqueta",
      args: [nombre],
    });
    etiquetasMap.set(nombre, Number(res.rows[0].id_etiqueta));
  }

  // 2. Insertar usuarios por lotes (batch)
  const userStatements = usuariosLimpios.map((u) => {
    const idUbicacion = u.pais && u.estado && u.ciudad
      ? ubicacionesMap.get(`${u.pais}|${u.estado}|${u.ciudad}`) ?? null
      : null;

    return {
      sql: `INSERT INTO usuarios (
        id_usuario, alias, fecha_ingreso, id_ubicacion, latitud, longitud,
        rango_edad, id_especie_fursona, id_interes_principal, id_plataforma_principal,
        es_artista, mensajes_30d, reacciones_30d, eventos_asistidos, comisiones_compradas,
        sentimiento_promedio, ultima_actividad, estatus, consentimiento_datos
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        u.id_usuario,
        u.alias,
        u.fecha_ingreso,
        idUbicacion,
        u.latitud,
        u.longitud,
        u.rango_edad,
        especiesMap.get(u.especie_fursona),
        interesesMap.get(u.interes_principal),
        plataformasMap.get(u.plataforma_principal),
        u.es_artista ? 1 : 0,
        u.mensajes_30d,
        u.reacciones_30d,
        u.eventos_asistidos,
        u.comisiones_compradas,
        u.sentimiento_promedio,
        u.ultima_actividad,
        u.estatus,
        u.consentimiento_datos ? 1 : 0,
      ],
    };
  });

  for (let i = 0; i < userStatements.length; i += 200) {
    await turso.batch(userStatements.slice(i, i + 200), "write");
  }
  console.log(`          -> ${usuariosLimpios.length} usuarios insertados en Turso.`);

  // 3. Insertar interacciones válidas y relaciones N:M en interaccion_etiquetas
  const interStatements = [];
  const tagStatements = [];

  for (const item of interaccionesValidas) {
    const idUbicacion = item.pais && item.estado && item.ciudad
      ? ubicacionesMap.get(`${item.pais}|${item.estado}|${item.ciudad}`) ?? null
      : null;

    interStatements.push({
      sql: `INSERT INTO interacciones (
        id_interaccion, id_usuario, timestamp_utc, id_canal, id_tema, tipo, texto,
        sentimiento, idioma, id_ubicacion, dispositivo, longitud_texto, reacciones_recibidas
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        item.id_interaccion,
        item.id_usuario,
        item.timestamp_utc,
        plataformasMap.get(item.canal),
        temasMap.get(item.tema),
        item.tipo,
        item.texto,
        item.sentimiento,
        item.idioma,
        idUbicacion,
        item.dispositivo,
        item.longitud_texto,
        item.reacciones_recibidas,
      ],
    });

    if (item.etiquetas) {
      for (const tag of item.etiquetas.split("|")) {
        tagStatements.push({
          sql: "INSERT INTO interaccion_etiquetas (id_interaccion, id_etiqueta) VALUES (?, ?)",
          args: [item.id_interaccion, etiquetasMap.get(tag)],
        });
      }
    }
  }

  await turso.batch(interStatements, "write");
  await turso.batch(tagStatements, "write");
  console.log(`          -> ${interaccionesValidas.length} interacciones y ${tagStatements.length} etiquetas asociadas insertadas en Turso.`);

  // --------------------------------------------------------------------------
  // ETAPA 8B: CARGA DE CUARENTENA Y BITÁCORA EN FIRESTORE (NoSQL)
  // --------------------------------------------------------------------------
  console.log("\n[ETAPA 8B] Cargando registros huérfanos y bitácora ETL en Google Cloud Firestore...");

  for (let i = 0; i < interaccionesCuarentena.length; i += 400) {
    const batch = firestore.batch();
    const chunk = interaccionesCuarentena.slice(i, i + 400);
    for (const docItem of chunk) {
      const ref = firestore.collection("cuarentena_interacciones").doc(docItem.id_interaccion);
      batch.set(ref, docItem);
    }
    await batch.commit();
  }

  const bitacoraDoc = {
    lote_etl_id: loteEtlId,
    ejecutado_en: new Date().toISOString(),
    estado: "completado",
    archivos_fuente: [
      "comunidad_virtual_usuarios.csv",
      "comunidad_virtual_1000_interacciones.csv",
    ],
    resumen_usuarios: {
      recibidos: rawUsuarios.length,
      duplicados_eliminados: dupUsuarios,
      aceptados_sql: usuariosLimpios.length,
      anonimizados_sin_consentimiento: anonimizadosSinConsentimiento,
      con_consentimiento_sin_coordenadas: conConsentimientoSinCoordenadas,
      aptos_mapa_calor: aptosMapaCalor,
    },
    resumen_interacciones: {
      recibidas: rawInteracciones.length,
      duplicados_eliminados: dupInteracciones,
      validas_cargadas_sql: interaccionesValidas.length,
      rechazadas_cuarentena_nosql: interaccionesCuarentena.length,
      reacciones_longitud_corregida: reaccionesLongitudCorregida,
      validas_de_usuarios_sin_consentimiento: validasDeUsuariosSinConsentimiento,
    },
    ejemplo_anonimizacion: ejemploAnonimizacion,
  };

  await firestore.collection("bitacora_etl").doc(loteEtlId).set(bitacoraDoc);
  console.log(`          -> ${interaccionesCuarentena.length} documentos guardados en 'cuarentena_interacciones'.`);
  console.log(`          -> Bitácora '${loteEtlId}' guardada en 'bitacora_etl'.`);

  console.log("\n=================================================================");
  console.log("PROCESO ETL FINALIZADO EXITOSAMENTE EN TURSO Y FIRESTORE");
  console.log("=================================================================");
}

runETL().catch((err) => {
  console.error("ERROR DURANTE LA EJECUCIÓN DEL ETL:", err);
  process.exit(1);
});
