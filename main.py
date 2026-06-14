import logging
import os
import re
from decimal import Decimal
from datetime import datetime, timedelta
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import pandas as pd
import pyodbc
import requests

BASE_DIR = os.path.dirname(__file__)
LOG_FILE = os.path.join(BASE_DIR, "lyon.log")

DEBUG_SQL_ONLY = False
CHUNK_SIZE = 500
SHOW_RESPONSE_COLUMNS = 8
ASSISTANCE_WINDOW_DAYS = 7
REQUEST_TIMEOUT = 120
MAX_ROW_ERRORS_TO_LOG = 5

INT_LIMITS = {
    "tinyint": (0, 255),
    "smallint": (-32768, 32767),
    "int": (-2147483648, 2147483647),
    "bigint": (-9223372036854775808, 9223372036854775807),
}
FLOAT_TYPES = {"float", "real", "decimal", "numeric", "money", "smallmoney"}
DATETIME_TYPES = {"date", "datetime", "datetime2", "smalldatetime", "datetimeoffset", "time"}
STRING_TYPES = {"varchar", "nvarchar", "char", "nchar", "text", "ntext"}

SQL_CONN_STR = (
    "Driver={ODBC Driver 17 for SQL Server};"
    "Server=tcp:estela.database.windows.net,1433;"
    "Database=estela;"
    "Uid=estela_sql_user;"
    "Pwd=UnaContraseñaFuerte123!;"
    "Encrypt=yes;"
    "TrustServerCertificate=no;"
    "Connection Timeout=30;"
)

BUSINESS_UNITS = {
    1: [23, 24],
    2: [29, 30, 31],
    3: [23, 24, 25],
    4: [25, 26, 27],
    5: [23],
    6: [5],
}

API_BASE_URL = "https://lyon.santos.com.mx/LyonUnificadoApi"
LOGIN_DATA = {
    "grant_type": "password",
    "userName": "dev_usr",
    "password": "pNBgAtf^QGq5@AGe",
}
ENDPOINTS = {
    "LyonAsistencias": "/api/Assistance?id=?&startDate=2024-12-02&endDate=2026-06-09&employeeId=0",
    "Variables": "/api/Variable?id=?&cycleId=?",
    "Jornadas": "/api/ExtraTaskCategory?id=?&cycleId=?",
    "Semanas": "/api/Week?id=?&cycleId=?",
    "Ciclos": "/api/Cycle?id=?",
    "Departamentos": "/api/Department?id=?",
}


def log(msg):
    logging.info(msg)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(f"{datetime.now().isoformat()} - {msg}\n")


def quote_ident(name):
    return f"[{str(name).replace(']', ']]')}]"


def qualified_table_name(table_name, schema_name="dbo"):
    return f"{quote_ident(schema_name)}.{quote_ident(table_name)}"


def format_context(table_name=None, business_id=None, cycle_id=None, start_date=None, end_date=None):
    parts = []
    if table_name:
        parts.append(f"tabla={table_name}")
    if business_id is not None:
        parts.append(f"business={business_id}")
    if cycle_id is not None:
        parts.append(f"cycle={cycle_id}")
    if start_date or end_date:
        parts.append(f"fechas={start_date or '?'}->{end_date or '?'}")
    return " | ".join(parts)


def summarize_columns(df, limit=SHOW_RESPONSE_COLUMNS):
    if df.empty:
        return "sin columnas"
    columns = list(df.columns[:limit])
    suffix = "..." if len(df.columns) > limit else ""
    return ", ".join(columns) + suffix


def extract_date_range(endpoint):
    parsed = urlparse(endpoint)
    query_params = parse_qs(parsed.query)
    start_date = query_params.get("startDate", [None])[0]
    end_date = query_params.get("endDate", [None])[0]
    return start_date, end_date


def build_endpoint_with_dates(endpoint, start_date, end_date):
    parsed = urlparse(endpoint)
    query_params = parse_qs(parsed.query)
    query_params["startDate"] = [start_date]
    query_params["endDate"] = [end_date]
    new_query = urlencode(query_params, doseq=True)
    return urlunparse(parsed._replace(query=new_query))


def iterate_date_windows(start_date, end_date, window_days):
    current_start = datetime.strptime(start_date, "%Y-%m-%d").date()
    final_end = datetime.strptime(end_date, "%Y-%m-%d").date()

    while current_start <= final_end:
        current_end = min(current_start + timedelta(days=window_days - 1), final_end)
        yield current_start.isoformat(), current_end.isoformat()
        current_start = current_end + timedelta(days=1)


def request_json(api_base_url, endpoint, headers, params, timeout=REQUEST_TIMEOUT):
    response = requests.get(
        f"{api_base_url}{endpoint}",
        headers=headers,
        params=params,
        timeout=timeout,
    )
    response.raise_for_status()
    return response.json()


def test_sql_connection():
    try:
        with pyodbc.connect(SQL_CONN_STR) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT GETDATE();")
            result = cursor.fetchone()
        log(f"SQL OK | fecha_servidor={result[0]}")
    except Exception as e:
        log(f"ERROR SQL | {e}")


def fetch_table_schema(conn, table_name):
    query = """
        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, ORDINAL_POSITION
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ?
        ORDER BY ORDINAL_POSITION
    """
    rows = pd.read_sql(query, conn, params=[table_name])
    return {
        row["COLUMN_NAME"]: {
            "data_type": str(row["DATA_TYPE"]).lower(),
            "is_nullable": str(row["IS_NULLABLE"]).upper() == "YES",
            "ordinal_position": int(row["ORDINAL_POSITION"]),
        }
        for _, row in rows.iterrows()
    }


def normalize_scalar(value):
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        try:
            value = value.item()
        except Exception:
            pass
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def coerce_series_for_sql(series, sql_type, column_name):
    if sql_type in INT_LIMITS:
        numeric_series = pd.to_numeric(series, errors="coerce")
        min_value, max_value = INT_LIMITS[sql_type]
        out_of_range = numeric_series.notna() & (
            (numeric_series < min_value) | (numeric_series > max_value)
        )
        if out_of_range.any():
            sample_values = numeric_series[out_of_range].head(3).tolist()
            log(
                f"RANGO INVALIDO | columna={column_name} | tipo_sql={sql_type} | "
                f"ejemplos={sample_values}"
            )
            numeric_series.loc[out_of_range] = pd.NA
        return numeric_series.map(lambda v: None if pd.isna(v) else int(v))

    if sql_type in FLOAT_TYPES:
        numeric_series = pd.to_numeric(series, errors="coerce")
        return numeric_series.map(lambda v: None if pd.isna(v) else float(v))

    if sql_type in DATETIME_TYPES:
        dt_series = pd.to_datetime(series, errors="coerce")
        return dt_series.map(lambda v: None if pd.isna(v) else v.to_pydatetime())

    if sql_type in STRING_TYPES:
        return series.map(lambda v: None if pd.isna(v) else str(v))

    return series.map(normalize_scalar)


def normalize_dataframe_for_sql(df, table_schema, table_name):
    ordered_columns = [
        column_name
        for column_name, _ in sorted(
            table_schema.items(),
            key=lambda item: item[1]["ordinal_position"],
        )
        if column_name in df.columns
    ]
    extra_columns = [column_name for column_name in df.columns if column_name not in ordered_columns]
    normalized_df = df[ordered_columns + extra_columns].copy()

    for column_name in normalized_df.columns:
        sql_info = table_schema.get(column_name)
        if not sql_info:
            normalized_df[column_name] = normalized_df[column_name].map(normalize_scalar)
            continue
        normalized_df[column_name] = coerce_series_for_sql(
            normalized_df[column_name],
            sql_info["data_type"],
            column_name,
        )

    log(
        f"SCHEMA | tabla={table_name} | columnas_insert={len(normalized_df.columns)} | "
        f"columnas_sql={len(table_schema)}"
    )
    return normalized_df


def extract_parameter_index(error_message):
    match = re.search(r"Parameter\s+(\d+)", str(error_message))
    if not match:
        return None
    return int(match.group(1))


def preview_value(value, max_length=120):
    text = repr(value)
    if len(text) > max_length:
        return text[: max_length - 3] + "..."
    return text


def sql_literal(value):
    if pd.isna(value):
        return "NULL"
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, Decimal):
        return format(value, "f")
    if hasattr(value, "isoformat") and value.__class__.__name__ in {"date", "datetime"}:
        return f"'{value.isoformat()}'"
    text = str(value).replace("'", "''")
    return f"N'{text}'"


def log_chunk_error_details(table_name, columns_list, error, row_values=None):
    parameter_index = extract_parameter_index(error)
    if parameter_index is not None and 1 <= parameter_index <= len(columns_list):
        bad_column = columns_list[parameter_index - 1]
        message = (
            f"DIAGNOSTICO | tabla={table_name} | parametro={parameter_index} | "
            f"columna={bad_column}"
        )
        if row_values is not None:
            message += f" | valor={preview_value(row_values[parameter_index - 1])}"
        log(message)
    elif row_values is not None:
        pairs = ", ".join(
            f"{column}={preview_value(value, 40)}"
            for column, value in zip(columns_list[:8], row_values[:8])
        )
        log(f"DIAGNOSTICO | tabla={table_name} | muestra_fila={pairs}")


def insert_chunk_with_row_diagnostics(conn, cursor, insert_sql, columns_list, chunk, table_name):
    inserted_rows = 0
    row_errors = 0

    for row_index, row_values in enumerate(chunk, start=1):
        try:
            cursor.execute(insert_sql, row_values)
            conn.commit()
            inserted_rows += 1
        except Exception as row_error:
            row_errors += 1
            if row_errors <= MAX_ROW_ERRORS_TO_LOG:
                log(
                    f"ROW ERROR | tabla={table_name} | fila_chunk={row_index} | "
                    f"error={row_error}"
                )
                log_chunk_error_details(table_name, columns_list, row_error, row_values)

    return inserted_rows, row_errors


def insert_rows_individually(conn, cursor, insert_sql, columns_list, rows, table_name):
    inserted_rows = 0
    row_errors = 0

    for row_index, row_values in enumerate(rows, start=1):
        try:
            cursor.execute(insert_sql, row_values)
            conn.commit()
            inserted_rows += 1
        except Exception as row_error:
            row_errors += 1
            if row_errors <= MAX_ROW_ERRORS_TO_LOG:
                log(
                    f"ROW ERROR | tabla={table_name} | fila_lote={row_index} | "
                    f"error={row_error}"
                )
                log_chunk_error_details(table_name, columns_list, row_error, row_values)

    return inserted_rows, row_errors


def insert_rows_with_literal_sql(conn, cursor, table_name, columns_list, rows):
    inserted_rows = 0
    row_errors = 0
    full_table_name = qualified_table_name(table_name)
    columns_sql = ", ".join(quote_ident(column_name) for column_name in columns_list)

    for row_index, row_values in enumerate(rows, start=1):
        values_sql = ", ".join(sql_literal(value) for value in row_values)
        row_insert_sql = f"INSERT INTO {full_table_name} ({columns_sql}) VALUES ({values_sql})"
        try:
            cursor.execute(row_insert_sql)
            conn.commit()
            inserted_rows += 1
        except Exception as row_error:
            row_errors += 1
            if row_errors <= MAX_ROW_ERRORS_TO_LOG:
                log(
                    f"ROW ERROR | tabla={table_name} | fila_lote={row_index} | "
                    f"error={row_error}"
                )
                sample_sql = row_insert_sql[:400] + ("..." if len(row_insert_sql) > 400 else "")
                log(f"SQL MUESTRA | tabla={table_name} | fila_lote={row_index} | {sample_sql}")

    return inserted_rows, row_errors


def insert_dataframe_to_sql(df, table_name, chunk_size=CHUNK_SIZE):
    stats = {
        "table_name": table_name,
        "received": len(df),
        "new_rows": len(df),
        "inserted": 0,
        "chunks_ok": 0,
        "chunks_error": 0,
        "skipped_empty": False,
    }

    try:
        with pyodbc.connect(SQL_CONN_STR) as conn:
            cursor = conn.cursor()
            full_table_name = qualified_table_name(table_name)
            table_schema = fetch_table_schema(conn, table_name)

            duplicate_key_map = {
                "Variable": ["BusinessNameId", "Date", "EmployeeId", "Concept"],
                "LyonAsistencias": ["Id"],
                "Jornadas": ["BusinessNameId", "CycleId", "EmployeeId", "Date"],
                "Semanas": ["BusinessNameId", "CycleId", "WeekNumber"],
                "Ciclos": ["BusinessNameId", "CycleId"],
                "Departamentos": ["BusinessNameId", "DepartmentId"],
            }

            if table_name in duplicate_key_map:
                try:
                    keys = duplicate_key_map[table_name]
                    where_clause = " AND ".join([f"{key} IS NOT NULL" for key in keys])
                    select_keys = ", ".join(quote_ident(key) for key in keys)
                    existing_query = f"SELECT {select_keys} FROM {full_table_name} WHERE {where_clause}"
                    existing_df = pd.read_sql(existing_query, conn)
                    df = df.merge(existing_df, on=keys, how="left", indicator=True)
                    df = df[df["_merge"] == "left_only"].drop(columns=["_merge"])
                    stats["new_rows"] = len(df)
                    log(f"FILTRO | tabla={table_name} | nuevos={len(df)} de {stats['received']}")
                except Exception as e:
                    log(f"ERROR FILTRO | tabla={table_name} | {e}")
                    return stats

            if df.empty:
                stats["skipped_empty"] = True
                log(f"VACIO | tabla={table_name} | nada por insertar")
                return stats

            df = normalize_dataframe_for_sql(df, table_schema, table_name)

            columns = ", ".join(quote_ident(column_name) for column_name in df.columns)
            columns_list = list(df.columns)
            placeholders = ", ".join(["?" for _ in df.columns])
            insert_sql = f"INSERT INTO {full_table_name} ({columns}) VALUES ({placeholders})"

            total_rows = len(df)
            total_chunks = (total_rows + chunk_size - 1) // chunk_size
            log(
                f"INSERT | tabla={table_name} | registros={total_rows} | "
                f"chunks={total_chunks} | chunk_size={chunk_size}"
            )

            data_tuples = [tuple(row) for row in df.itertuples(index=False, name=None)]

            for i in range(0, len(data_tuples), chunk_size):
                chunk = data_tuples[i:i + chunk_size]
                chunk_number = i // chunk_size + 1
                start_row = i + 1
                end_row = i + len(chunk)
                progress_pct = (end_row / total_rows) * 100 if total_rows else 100

                if table_name == "LyonAsistencias":
                    inserted_rows, row_errors = insert_rows_with_literal_sql(
                        conn,
                        cursor,
                        table_name,
                        columns_list,
                        chunk,
                    )
                    if inserted_rows > 0:
                        stats["inserted"] += inserted_rows
                        stats["chunks_ok"] += 1
                        log(
                            f"CHUNK OK | tabla={table_name} | {chunk_number}/{total_chunks} | "
                            f"filas={start_row}-{end_row} de {total_rows} | insertadas={inserted_rows} | "
                            f"errores_fila={row_errors} | avance={progress_pct:.1f}%"
                        )
                    else:
                        stats["chunks_error"] += 1
                        log(
                            f"CHUNK ERROR | tabla={table_name} | {chunk_number}/{total_chunks} | "
                            f"sin filas insertadas | errores_fila={row_errors}"
                        )
                    continue

                try:
                    cursor.executemany(insert_sql, chunk)
                    conn.commit()
                    stats["inserted"] += len(chunk)
                    stats["chunks_ok"] += 1
                    log(
                        f"CHUNK OK | tabla={table_name} | {chunk_number}/{total_chunks} | "
                        f"filas={start_row}-{end_row} de {total_rows} | avance={progress_pct:.1f}%"
                    )
                except pyodbc.IntegrityError as e:
                    stats["chunks_error"] += 1
                    log(f"CHUNK INTEGRITY | tabla={table_name} | {chunk_number}/{total_chunks} | {e}")
                    log_chunk_error_details(table_name, columns_list, e)
                except Exception as e:
                    stats["chunks_error"] += 1
                    log(f"CHUNK ERROR | tabla={table_name} | {chunk_number}/{total_chunks} | {e}")
                    log_chunk_error_details(table_name, columns_list, e)
                    inserted_rows, row_errors = insert_chunk_with_row_diagnostics(
                        conn,
                        cursor,
                        insert_sql,
                        columns_list,
                        chunk,
                        table_name,
                    )
                    if inserted_rows > 0:
                        stats["inserted"] += inserted_rows
                        log(
                            f"CHUNK PARCIAL | tabla={table_name} | {chunk_number}/{total_chunks} | "
                            f"insertadas={inserted_rows} | filas_error={row_errors}"
                        )
    except Exception as e:
        log(f"ERROR INSERT | tabla={table_name} | {e}")

    return stats


def run():
    if DEBUG_SQL_ONLY:
        test_sql_connection()
        return

    log("INICIO | Lyon API CLI")

    try:
        login_response = requests.post(
            f"{API_BASE_URL}/Token",
            data=LOGIN_DATA,
            timeout=REQUEST_TIMEOUT,
        )
        login_response.raise_for_status()
        token = login_response.json().get("access_token")
        if not token:
            raise Exception("Token no encontrado en respuesta de login.")

        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

        total_requests = 0
        total_records = 0
        total_inserted = 0
        total_errors = 0

        for business_id, cycle_ids in BUSINESS_UNITS.items():
            log(f"BUSINESS | id={business_id} | ciclos={len(cycle_ids)}")

            for cycle_id in cycle_ids:
                log(f"CYCLE | business={business_id} | cycle={cycle_id}")

                for table_name, endpoint in ENDPOINTS.items():
                    try:
                        dynamic_endpoint = endpoint
                        params = {}
                        start_date, end_date = extract_date_range(endpoint)

                        if "id=" in endpoint:
                            dynamic_endpoint = dynamic_endpoint.replace("id=?", f"id={business_id}")
                            params["BusinessNameId"] = business_id

                        if "cycleId=?" in endpoint:
                            dynamic_endpoint = dynamic_endpoint.replace("cycleId=?", f"cycleId={cycle_id}")
                            params["cycleId"] = cycle_id

                        context = format_context(
                            table_name=table_name,
                            business_id=business_id,
                            cycle_id=cycle_id,
                            start_date=start_date,
                            end_date=end_date,
                        )
                        if table_name == "LyonAsistencias" and start_date and end_date:
                            windows = list(iterate_date_windows(start_date, end_date, ASSISTANCE_WINDOW_DAYS))
                            log(
                                f"PLAN | {context} | ventanas={len(windows)} | "
                                f"dias_por_ventana={ASSISTANCE_WINDOW_DAYS}"
                            )

                            for window_index, (window_start, window_end) in enumerate(windows, start=1):
                                window_endpoint = build_endpoint_with_dates(
                                    dynamic_endpoint,
                                    window_start,
                                    window_end,
                                )
                                window_context = format_context(
                                    table_name=table_name,
                                    business_id=business_id,
                                    cycle_id=cycle_id,
                                    start_date=window_start,
                                    end_date=window_end,
                                )
                                total_requests += 1
                                log(
                                    f"REQUEST | {window_context} | ventana={window_index}/{len(windows)}"
                                )

                                data = request_json(API_BASE_URL, window_endpoint, headers, params)
                                if isinstance(data, dict) and "data" in data:
                                    data = data["data"]

                                df = pd.DataFrame(data)
                                total_records += len(df)
                                log(
                                    f"RESPONSE | {window_context} | ventana={window_index}/{len(windows)} | "
                                    f"registros={len(df)} | columnas={summarize_columns(df)}"
                                )

                                if df.empty:
                                    log(f"SKIP | {window_context} | ventana={window_index}/{len(windows)} | sin datos")
                                    continue

                                insert_stats = insert_dataframe_to_sql(df, table_name)
                                total_inserted += insert_stats["inserted"]
                                total_errors += insert_stats["chunks_error"]
                        else:
                            total_requests += 1
                            log(f"REQUEST | {context}")

                            data = request_json(API_BASE_URL, dynamic_endpoint, headers, params)

                            if isinstance(data, dict) and "data" in data:
                                data = data["data"]

                            df = pd.DataFrame(data)
                            total_records += len(df)
                            log(
                                f"RESPONSE | {context} | registros={len(df)} | "
                                f"columnas={summarize_columns(df)}"
                            )

                            if df.empty:
                                log(f"SKIP | {context} | sin datos")
                                continue

                            insert_stats = insert_dataframe_to_sql(df, table_name)
                            total_inserted += insert_stats["inserted"]
                            total_errors += insert_stats["chunks_error"]
                    except Exception as e:
                        total_errors += 1
                        log(
                            f"ERROR REQUEST | tabla={table_name} | business={business_id} | "
                            f"cycle={cycle_id} | {e}"
                        )

        log(
            f"FIN | requests={total_requests} | registros_recibidos={total_records} | "
            f"registros_insertados={total_inserted} | errores={total_errors}"
        )
    except Exception as e:
        log(f"ERROR FLUJO | {e}")


if __name__ == "__main__":
    run()
