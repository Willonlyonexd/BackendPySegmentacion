-- =============================================
-- Stored Procedure: SP_PR_OBTIENE_SOLICITADOS_DIM
-- Description: Obtiene montos solicitados por dimensiones
-- Platform: SAP HANA
-- =============================================

CREATE FUNCTION SP_PR_OBTIENE_SOLICITADOS_DIM
(	
	_DimensionNR1 VARCHAR(50),
	_DimensionNR2 VARCHAR(50),
	_DimensionNR3 VARCHAR(50),
	_DimensionNR4 VARCHAR(50),
	_DimensionNR5 VARCHAR(50),
	_IdProyecto VARCHAR(50),
	_FechaIni DATETIME,
	_FechaFin DATETIME
)
RETURNS TABLE(
	AcctCode	NVARCHAR(15), 
	SOLICITADO	DECIMAL(28,6),
	FECHA		TIMESTAMP,
	DIM1 		NVARCHAR(8),
	DIM2 		NVARCHAR(8),
	DIM3		NVARCHAR(8),
	DIM4		NVARCHAR(8),
	DIM5		NVARCHAR(8),
	PROYECTO	NVARCHAR(20)	
)
LANGUAGE SQLSCRIPT AS	
BEGIN
RETURN

	-- DIMENSIONES
	-- '%' = TODOS
	--  ''= NINGUNO
	--IF IFNULL(:_DimensionNR1,'')='' THEN 
	--		SELECT '' INTO _DimensionNR1 FROM DUMMY;
	--ELSE
	--		IF :_DimensionNR1='%' THEN 
	--			SELECT '%' INTO _DimensionNR1 FROM DUMMY;
	--		END IF;
	--END IF;

	--IF IFNULL(:_DimensionNR2,'')='' THEN 
	--		SELECT '' INTO _DimensionNR2 FROM DUMMY;
	--ELSE
	--		IF :_DimensionNR2='%' THEN 
	--			SELECT '%' INTO _DimensionNR2 FROM DUMMY;
	--		END IF;
	--END IF;	
	
	--IF IFNULL(:_DimensionNR3,'')='' THEN 
	--		SELECT '' INTO _DimensionNR3 FROM DUMMY;
	--ELSE
	--		IF :_DimensionNR3='%' THEN 
	--			SELECT '%' INTO _DimensionNR3 FROM DUMMY;
	--		END IF;
	--END IF;
	
	--IF IFNULL(:_DimensionNR4,'')='' THEN 
	--		SELECT '' INTO _DimensionNR4 FROM DUMMY;
	--ELSE
	--		IF :_DimensionNR4='%' THEN 
	--			SELECT '%' INTO _DimensionNR4 FROM DUMMY;
	--		END IF;
	--END IF;
	
	--IF IFNULL(:_DimensionNR5,'')='' THEN 
	--		SELECT '' INTO _DimensionNR5 FROM DUMMY;
	--ELSE
	--		IF :_DimensionNR5='%' THEN 
	--			SELECT '%' INTO _DimensionNR5 FROM DUMMY;
	--		END IF;
	--END IF;
	
	-- PROYECTOS
	--IF IFNULL(:_IdProyecto, '') = '' THEN
	--	 	SELECT '' INTO _IdProyecto FROM DUMMY;
	--ELSE
	--		IF :_IdProyecto='%' THEN 
	--	 		SELECT '%' INTO _IdProyecto FROM DUMMY;
	--	 	END IF;
	--END IF;
	
	-- CONSULTA SOLICITADO
	-- Primera parte: Solicitudes con proyecto configuradas en presupuesto
	SELECT 
		T0."AcctCode" "ACCTCODE", 
		IFNULL(SUM(T0."LineTotal"), 0) "SOLICITADO", 
		T0."DocDate" "FECHA", 
		T0."OcrCode" "DIM1", 
		T0."OcrCode2" "DIM2", 
		T0."OcrCode3" "DIM3", 
		T0."OcrCode4" "DIM4", 
		T0."OcrCode5" "DIM5", 
		T0."Project" "PROYECTO" 
	FROM PRQ1 T0
	INNER JOIN OPRQ T1 ON T0."DocEntry" = T1."DocEntry"
	WHERE IFNULL(T0."OcrCode", '') LIKE :_DimensionNR1 
		AND IFNULL(T0."OcrCode2", '') LIKE :_DimensionNR2 
		AND IFNULL(T0."OcrCode3", '') LIKE :_DimensionNR3  
		AND IFNULL(T0."OcrCode4", '') LIKE :_DimensionNR4 
		AND IFNULL(T0."OcrCode5", '') LIKE :_DimensionNR5
		AND IFNULL(T0."Project", '') LIKE :_IdProyecto 
		AND T1."CANCELED" = 'N' 
		AND T1."WddStatus" NOT IN ('N', 'C') 
		AND T0."LineStatus" = 'O'
		AND (T0."TargetType" = '540000006' OR T0."TargetType" = '-1')  -- 540000006=Oferta de Compra-Cotizacion
		AND T0."DocDate" >= :_FechaIni 
		AND T0."DocDate" <= :_FechaFin
		AND T0."AcctCode" IN (
			SELECT T1."AcctCode"   
			FROM OBGS T0 
			INNER JOIN OBGT T1 ON T0."AbsId" = T1."Instance"
			INNER JOIN BGT2 T2 ON T1."AbsId" = T2."BudgId" AND T2."DimCode" = '2'
			INNER JOIN OACT T3 ON T1."AcctCode" = T3."AcctCode" 
			WHERE YEAR(T0."FinancYear") = YEAR(:_FechaIni) 
				AND T0."IsMain" <> 'Y' 
				AND T0."U_PRINCIPALCC" = 'Y'
				AND (T1."DebLTotal" > 0 OR T1."CredLTotal" > 0)  -- Solo los configurados en la OBGT
		)
	GROUP BY T0."AcctCode", T0."DocDate", T0."OcrCode", T0."OcrCode2", T0."OcrCode3", T0."OcrCode4", T0."OcrCode5", T0."Project"

	UNION ALL

	-- Segunda parte: Solicitudes sin proyecto marcadas como excluidas (SOL)
	-- Tomadas en cuenta porque de estas parten hacia el pedido
	SELECT 
		T0."AcctCode" "ACCTCODE", 
		IFNULL(SUM(T0."LineTotal"), 0) "SOLICITADO", 
		T0."DocDate" "FECHA", 
		T0."OcrCode" "DIM1", 
		T0."OcrCode2" "DIM2", 
		T0."OcrCode3" "DIM3", 
		T0."OcrCode4" "DIM4", 
		T0."OcrCode5" "DIM5", 
		T0."Project" "PROYECTO" 
	FROM PRQ1 T0
	INNER JOIN OPRQ T1 ON T0."DocEntry" = T1."DocEntry"
	INNER JOIN OACT T2 ON T0."AcctCode" = T2."AcctCode" 
	WHERE IFNULL(T0."OcrCode", '') LIKE :_DimensionNR1 
		AND IFNULL(T0."OcrCode2", '') LIKE :_DimensionNR2 
		AND IFNULL(T0."OcrCode3", '') LIKE :_DimensionNR3  
		AND IFNULL(T0."OcrCode4", '') LIKE :_DimensionNR4 
		AND IFNULL(T0."OcrCode5", '') LIKE :_DimensionNR5
		AND IFNULL(T0."Project", '') = ''  -- Sin proyecto 
		AND T1."CANCELED" = 'N' 
		AND T1."WddStatus" NOT IN ('N', 'C') 
		AND T0."LineStatus" = 'O'
		AND (T0."TargetType" = '540000006' OR T0."TargetType" = '-1')  -- 540000006=Oferta de Compra-Cotizacion
		AND T0."DocDate" >= :_FechaIni 
		AND T0."DocDate" <= :_FechaFin
		AND T2."U_PR_NOAPLICAFORM" LIKE '%SOL%'  -- Marcadas como EXCLUIDAS
		AND T0."AcctCode" IN (
			SELECT T1."AcctCode"   
			FROM OBGS T0 
			INNER JOIN OBGT T1 ON T0."AbsId" = T1."Instance"
			INNER JOIN BGT2 T2 ON T1."AbsId" = T2."BudgId" AND T2."DimCode" = '2'
			INNER JOIN OACT T3 ON T1."AcctCode" = T3."AcctCode" 
			WHERE YEAR(T0."FinancYear") = YEAR(:_FechaIni) 
				AND T0."IsMain" <> 'Y' 
				AND T0."U_PRINCIPALCC" = 'Y'
				AND (T1."DebLTotal" > 0 OR T1."CredLTotal" > 0)  -- Solo los configurados en la OBGT
		)
	GROUP BY T0."AcctCode", T0."DocDate", T0."OcrCode", T0."OcrCode2", T0."OcrCode3", T0."OcrCode4", T0."OcrCode5", T0."Project";

END;
