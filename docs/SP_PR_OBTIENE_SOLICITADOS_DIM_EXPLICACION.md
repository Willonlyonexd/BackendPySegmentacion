# Explicación del Procedimiento Almacenado SP_PR_OBTIENE_SOLICITADOS_DIM

## Pregunta
**¿De dónde saca el valor final de "SOLICITADO"?**

## Respuesta

El valor final de **"SOLICITADO"** proviene de la suma (`SUM`) del campo `LineTotal` de la tabla `PRQ1` (líneas de solicitudes de compra), agregado a través de dos consultas combinadas con `UNION ALL`.

### Fuentes de Datos

#### 1. Primera Consulta - Solicitudes con Proyecto
```sql
SELECT T0."AcctCode", IFNULL(SUM(T0."LineTotal"), 0) "SOLICITADO", ...
FROM PRQ1 T0
INNER JOIN OPRQ T1 ON T0."DocEntry" = T1."DocEntry"
WHERE ...
```

**Origen:** Líneas de solicitudes de compra (`PRQ1`) que cumplen con:
- Tienen dimensiones especificadas (DIM1-DIM5)
- Tienen proyecto asignado
- No están canceladas (`CANCELED = 'N'`)
- Estado de flujo de trabajo diferente de 'N' o 'C'
- Estado de línea abierto (`LineStatus = 'O'`)
- Tipo de destino es Oferta de Compra (`TargetType = '540000006'`) o sin tipo (`-1`)
- Fecha dentro del rango especificado
- La cuenta está configurada en el presupuesto (`OBGT`) del año fiscal

#### 2. Segunda Consulta - Solicitudes sin Proyecto (Excluidas)
```sql
SELECT T0."AcctCode", IFNULL(SUM(T0."LineTotal"), 0) "SOLICITADO", ...
FROM PRQ1 T0
INNER JOIN OPRQ T1 ON T0."DocEntry" = T1."DocEntry"
INNER JOIN OACT T2 ON T0."AcctCode" = T2."AcctCode"
WHERE ...
AND IFNULL(T0."Project", '') = ''  -- Sin proyecto
AND T2."U_PR_NOAPLICAFORM" LIKE '%SOL%'  -- Marcadas como excluidas
```

**Origen:** Líneas de solicitudes de compra (`PRQ1`) que cumplen con:
- Mismos criterios de la primera consulta EXCEPTO:
  - **NO tienen proyecto asignado** (`Project = ''`)
  - La cuenta tiene el campo `U_PR_NOAPLICAFORM` que contiene 'SOL' (marcadas como excluidas del formulario)

### Cálculo del Valor Final

El valor de **SOLICITADO** se calcula como:
```
SOLICITADO = IFNULL(SUM(T0."LineTotal"), 0)
```

Donde:
- `T0."LineTotal"` es el total de cada línea de la solicitud de compra
- `SUM()` suma todos los valores de las líneas que cumplen los criterios
- `IFNULL(..., 0)` garantiza que si no hay datos, se devuelva 0 en lugar de NULL
- Se agrupa por: `AcctCode`, `DocDate`, `OcrCode` (DIM1-5), y `Project`

### Resultado Final

El procedimiento retorna la **UNIÓN** de ambas consultas (`UNION ALL`), lo que significa que:
1. Se suman los montos de solicitudes CON proyecto configuradas en presupuesto
2. Se suman los montos de solicitudes SIN proyecto marcadas como excluidas (SOL)
3. Ambos conjuntos se combinan en un único resultado

### Tablas Involucradas

- **PRQ1**: Líneas de solicitudes de compra (detalle)
- **OPRQ**: Encabezado de solicitudes de compra
- **OACT**: Plan de cuentas contables
- **OBGS**: Escenarios presupuestarios
- **OBGT**: Presupuestos por cuenta
- **BGT2**: Dimensiones del presupuesto

### Notas Importantes

1. Solo se consideran solicitudes **abiertas** (`LineStatus = 'O'`)
2. Solo se incluyen solicitudes **no canceladas** (`CANCELED = 'N'`)
3. Las cuentas deben estar configuradas en el presupuesto del año fiscal correspondiente
4. Se utiliza `LIKE` para filtrar dimensiones y proyectos, permitiendo comodines (%, '')
5. El presupuesto debe ser del año fiscal correspondiente a `_FechaIni`
6. Solo presupuestos no principales (`IsMain <> 'Y'`) marcados como principales de centro de costo (`U_PRINCIPALCC = 'Y'`)

---

## English Translation

# Explanation of Stored Procedure SP_PR_OBTIENE_SOLICITADOS_DIM

## Question
**Where does the final value of "SOLICITADO" (Requested) come from?**

## Answer

The final value of **"SOLICITADO"** comes from the sum (`SUM`) of the `LineTotal` field from the `PRQ1` table (purchase requisition lines), aggregated through two queries combined with `UNION ALL`.

### Data Sources

#### 1. First Query - Requisitions with Project
Retrieves requisition lines that:
- Have specified dimensions (DIM1-DIM5)
- Have an assigned project
- Are not cancelled
- Have open line status
- Are in the date range
- Account is configured in the budget

#### 2. Second Query - Requisitions without Project (Excluded)
Retrieves requisition lines that:
- Same criteria as first query EXCEPT:
  - **No project assigned** (`Project = ''`)
  - Account marked as excluded (`U_PR_NOAPLICAFORM` contains 'SOL')

### Final Value Calculation

The **SOLICITADO** value is calculated as:
```
SOLICITADO = IFNULL(SUM(T0."LineTotal"), 0)
```

Where:
- `T0."LineTotal"` is the total of each purchase requisition line
- `SUM()` aggregates all values from lines meeting the criteria
- `IFNULL(..., 0)` ensures 0 is returned instead of NULL if no data exists
- Grouped by: `AcctCode`, `DocDate`, `OcrCode` (DIM1-5), and `Project`

### Final Result

The procedure returns the **UNION** of both queries (`UNION ALL`), meaning:
1. Amounts from requisitions WITH project configured in budget
2. Amounts from requisitions WITHOUT project marked as excluded (SOL)
3. Both sets are combined into a single result

### Tables Involved

- **PRQ1**: Purchase requisition lines (detail)
- **OPRQ**: Purchase requisition header
- **OACT**: Chart of accounts
- **OBGS**: Budget scenarios
- **OBGT**: Budgets by account
- **BGT2**: Budget dimensions

### Important Notes

1. Only **open** requisitions are considered (`LineStatus = 'O'`)
2. Only **non-cancelled** requisitions are included (`CANCELED = 'N'`)
3. Accounts must be configured in the fiscal year budget
4. Uses `LIKE` for filtering dimensions and projects, allowing wildcards (%, '')
5. Budget must be from the fiscal year corresponding to `_FechaIni`
6. Only non-main budgets (`IsMain <> 'Y'`) marked as main cost center (`U_PRINCIPALCC = 'Y'`)
