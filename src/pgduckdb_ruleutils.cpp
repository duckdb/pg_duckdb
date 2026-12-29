#include "duckdb.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "pgduckdb/pg/string_utils.hpp"
#include "pgduckdb/pgduckdb_types.hpp"
#include "pgduckdb/pgduckdb_ddl.hpp"
#include "pgduckdb/pg/relations.hpp"
#include "pgduckdb/pg/locale.hpp"

#include <cfloat>

extern "C" {
#include "postgres.h"

#include "access/relation.h"
#include "access/htup_details.h"
#include "catalog/pg_class.h"
#include "catalog/heap.h"
#include "catalog/pg_collation.h"
#include "commands/dbcommands.h"
#include "commands/tablecmds.h"
#include "datatype/timestamp.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "lib/stringinfo.h"
#include "parser/parsetree.h"
#include "parser/parse_coerce.h"
#include "parser/parse_collate.h"
#include "parser/parse_expr.h"
#include "parser/parse_relation.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/relcache.h"
#include "utils/rel.h"
#include "nodes/print.h"
#include "utils/rls.h"
#include "utils/syscache.h"
#include "storage/lockdefs.h"

#include "pgduckdb/vendor/pg_ruleutils.h"
#include "pgduckdb/pgduckdb_ruleutils.h"
#include "pgduckdb/vendor/pg_list.hpp"
}

#include "pgduckdb/pgduckdb.h"
#include "pgduckdb/pgduckdb_foreign_tables.hpp"
#include "pgduckdb/pgduckdb_table_am.hpp"
#include "pgduckdb/pgduckdb_duckdb.hpp"
#include "pgduckdb/pgduckdb_metadata_cache.hpp"
#include "pgduckdb/pgduckdb_userdata_cache.hpp"

extern "C" {
bool outermost_query = true;

char *
pgduckdb_function_name(Oid function_oid, bool *use_variadic_p) {
	if (!pgduckdb::IsDuckdbOnlyFunction(function_oid)) {
		return nullptr;
	}

	/*
	 * DuckDB currently doesn't support variadic functions, so we can just
	 * always set this pointer to false.
	 */
	if (use_variadic_p) {
		*use_variadic_p = false;
	}

	auto func_name = get_func_name(function_oid);
	return psprintf("system.main.%s", quote_identifier(func_name));
}

bool
pgduckdb_is_unresolved_type(Oid type_oid) {
	return type_oid == pgduckdb::DuckdbUnresolvedTypeOid();
}

bool
pgduckdb_is_duckdb_row(Oid type_oid) {
	return type_oid == pgduckdb::DuckdbRowOid();
}

/*
 * We never want to show some of our unresolved types in the DuckDB query.
 * These types only exist to make the Postgres parser and its type resolution
 * happy. DuckDB can simply figure out the correct type itself without an
 * explicit cast.
 */
bool
pgduckdb_is_fake_type(Oid type_oid) {
	if (pgduckdb_is_unresolved_type(type_oid)) {
		return true;
	}

	if (pgduckdb_is_duckdb_row(type_oid)) {
		return true;
	}

	if (pgduckdb::DuckdbJsonOid() == type_oid) {
		return true;
	}

	return false;
}

/*
 * Returns true if the function expression of a cast, that applies the given
 * type modifier, is a length coercion that DuckDB does not do like Postgres
 * does, and that we therefore deparse as a different expression than only the
 * cast. See pgduckdb_apply_length_coercion for those expressions.
 */
static bool
IsRewrittenLengthCoercion(FuncExpr *expr, int32 typmod) {
	switch (expr->funcresulttype) {
	case VARCHAROID:
	case BPCHAROID:
		/*
		 * Only explicit casts truncate. An assignment cast throws an error
		 * when the string is too long, which we cannot express, so those are
		 * left alone.
		 */
		return expr->funcformat == COERCE_EXPLICIT_CAST && typmod >= (int32)VARHDRSZ;
	case TIMESTAMPOID:
	case TIMESTAMPTZOID:
		return typmod >= 0 && typmod <= MAX_TIMESTAMP_PRECISION;
	default:
		return false;
	}
}

/*
 * Returns the type modifier to deparse the cast with, for the function
 * expression of a cast that applies the given type modifier. That is no type
 * modifier at all for a length coercion that pgduckdb_apply_length_coercion
 * deparses as a different expression.
 */
int32
pgduckdb_length_coercion_cast_typmod(FuncExpr *expr, int32 typmod) {
	return IsRewrittenLengthCoercion(expr, typmod) ? -1 : typmod;
}

/*
 * DuckDB does not apply the type modifier of some types like Postgres does:
 *
 * - It accepts a cast to varchar(n) or char(n), but it ignores the length: its
 *   VARCHAR is always unlimited. In Postgres an explicit cast to such a type
 *   truncates the string to n characters.
 * - It casts a timestamp(p) to a type that stores seconds (p = 0),
 *   milliseconds (p = 1 to 3) or microseconds (p = 4 to 6), so the fraction
 *   is only rounded to 0, 3 or 6 digits, and it does not accept a precision
 *   for timestamptz at all. Postgres rounds the fraction to p digits.
 *
 * So instead of only the cast we generate an expression that does the same in
 * DuckDB as the cast does in Postgres:
 *
 * s::varchar(2)     ->  left((s)::character varying, 2)
 * s::char(2)        ->  rtrim(left((s)::bpchar, 2), ' ')
 * t::timestamp(2)   ->  (CASE WHEN isfinite(T)
 *                             THEN make_timestamp(round(epoch_us(T) - E, -4) + E)
 *                             ELSE T END)
 *                       where T is (t)::timestamp without time zone
 *                       and E is 946684800000000
 * t::timestamptz(2) ->  the same with make_timestamptz
 *
 * Like Postgres, left() counts characters and not bytes. A char(n) is not
 * padded but stripped of its trailing spaces, because that is what such a
 * value looks like in DuckDB: we also strip the padding when DuckDB reads a
 * char(n) column from a Postgres table, and Postgres ignores trailing spaces
 * of a char(n) anyway. A result column of such a type is padded again when it
 * gets back to Postgres.
 *
 * Postgres rounds a timestamp half away from zero, where zero is its epoch
 * 2000-01-01 (see AdjustTimestampForTypmod), which matters for a timestamp
 * before that date that is exactly halfway. So we subtract that epoch (E, in
 * microseconds since 1970) from the microseconds since 1970, and round()
 * with a negative number of digits does the same with that integer. Infinite
 * timestamps don't have an epoch, and stay as they are.
 *
 * This is called with the function expression of a cast and the type modifier
 * that it applies, right after the cast itself was deparsed with the type
 * modifier that pgduckdb_length_coercion_cast_typmod returned. cast_start is
 * the position in the buffer where the deparsed cast starts. We replace it
 * with the expression, in which the deparsed cast can be needed several times.
 */
void
pgduckdb_apply_length_coercion(StringInfo buf, int cast_start, FuncExpr *expr, int32 typmod) {
	if (!IsRewrittenLengthCoercion(expr, typmod)) {
		return;
	}

	char *cast = pstrdup(buf->data + cast_start);
	buf->len = cast_start;
	buf->data[buf->len] = '\0';

	switch (expr->funcresulttype) {
	case VARCHAROID:
		appendStringInfo(buf, "left(%s, %d)", cast, typmod - (int32)VARHDRSZ);
		break;
	case BPCHAROID:
		appendStringInfo(buf, "rtrim(left(%s, %d), ' ')", cast, typmod - (int32)VARHDRSZ);
		break;
	case TIMESTAMPOID:
	case TIMESTAMPTZOID: {
		/* Microseconds are all that a timestamp has, so nothing to round */
		if (typmod == MAX_TIMESTAMP_PRECISION) {
			appendStringInfoString(buf, cast);
			break;
		}

		const char *make_timestamp = expr->funcresulttype == TIMESTAMPOID ? "make_timestamp" : "make_timestamptz";
		int64 postgres_epoch = (int64)(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY;
		appendStringInfo(buf,
		                 "(CASE WHEN isfinite(%s) THEN %s(round(epoch_us(%s) - " INT64_FORMAT ", %d) + " INT64_FORMAT
		                 ") ELSE %s END)",
		                 cast, make_timestamp, cast, postgres_epoch, typmod - MAX_TIMESTAMP_PRECISION, postgres_epoch,
		                 cast);
		break;
	}
	default:
		break;
	}

	pfree(cast);
}

/*
 * Returns the DuckDB type for a cast of a value of the given type to a NUMERIC
 * without a precision, or NULL if the value already has the right type. See
 * pgduckdb_append_numeric_cast.
 */
static const char *
BareNumericTypeName(Oid source_type) {
	switch (getBaseType(source_type)) {
	case NUMERICOID:
		return NULL;
	case INT2OID:
		return "decimal(5,0)";
	case INT4OID:
		return "decimal(10,0)";
	case INT8OID:
		return "decimal(19,0)";
	default:
		return "double";
	}
}

/*
 * Writes the cast of arg, which was just written to buf, if it is a cast to
 * NUMERIC or NUMERIC[] without a precision. Returns false for all other casts.
 *
 * Such a NUMERIC keeps all digits in Postgres, but DuckDB reads it as
 * DECIMAL(18,3): it rounds to three decimals and fails for more than 15 integer
 * digits. DuckDB has no type that holds every NUMERIC, so we choose one by the
 * type of the value:
 *
 * - A numeric(p,s) already is a DECIMAL(p,s), and gets no cast at all.
 * - An integer gets a DECIMAL with as many digits as the type can have.
 * - Everything else becomes a DOUBLE, like a NUMERIC column without a precision
 *   does (see ConvertPostgresToBaseDuckColumnType). It has about as many digits
 *   as the NUMERIC that Postgres makes from a double precision value.
 *
 * A real takes the detour through its text, because its shortest text is what
 * the user expects: 0.1::real is 0.1 as a NUMERIC, but 0.10000000149011612 as a
 * DOUBLE.
 */
bool
pgduckdb_append_numeric_cast(StringInfo buf, const Node *arg, Oid result_type, int32 result_typmod) {
	if (result_typmod >= 0 || (result_type != NUMERICOID && result_type != NUMERICARRAYOID)) {
		return false;
	}

	Oid source_type = getBaseType(exprType(arg));
	Oid source_element_type = get_element_type(source_type);
	if (OidIsValid(source_element_type)) {
		source_type = getBaseType(source_element_type);
	}

	const char *type_name = BareNumericTypeName(source_type);
	if (!type_name) {
		return true;
	}

	const char *array_suffix = result_type == NUMERICARRAYOID ? "[]" : "";
	if (source_type == FLOAT4OID) {
		appendStringInfo(buf, "::varchar%s", array_suffix);
	}
	appendStringInfo(buf, "::%s%s", type_name, array_suffix);
	return true;
}

static bool IsDoubleNumeric(const Node *node);

static bool
AnyDoubleNumeric(const List *nodes) {
	ListCell *lc;
	foreach (lc, nodes) {
		const Node *node = (const Node *)lfirst(lc);
		if (IsA(node, TargetEntry)) {
			node = (const Node *)((const TargetEntry *)node)->expr;
		}
		if (IsDoubleNumeric(node)) {
			return true;
		}
	}
	return false;
}

/*
 * Returns true if we know that DuckDB evaluates this NUMERIC expression as a
 * DOUBLE, because of a cast that pgduckdb_append_numeric_cast writes as such.
 */
static bool
IsDoubleNumeric(const Node *node) {
	if (!node || exprType(node) != NUMERICOID) {
		return false;
	}

	const Node *cast_arg = NULL;
	switch (nodeTag(node)) {
	case T_RelabelType:
		cast_arg = (const Node *)((const RelabelType *)node)->arg;
		break;
	case T_CoerceViaIO:
		cast_arg = (const Node *)((const CoerceViaIO *)node)->arg;
		break;
	case T_FuncExpr: {
		const FuncExpr *func = (const FuncExpr *)node;
		if (func->funcformat != COERCE_EXPLICIT_CAST || exprIsLengthCoercion(node, NULL)) {
			return false;
		}
		cast_arg = (const Node *)linitial(func->args);
		break;
	}
	case T_OpExpr: {
		const OpExpr *op = (const OpExpr *)node;
		switch (get_opcode(op->opno)) {
		case F_NUMERIC_ADD:
		case F_NUMERIC_SUB:
		case F_NUMERIC_MUL:
		case F_NUMERIC_DIV:
		case F_NUMERIC_MOD:
		case F_NUMERIC_UMINUS:
			return AnyDoubleNumeric(op->args);
		default:
			return false;
		}
	}
	case T_Aggref: {
		const Aggref *agg = (const Aggref *)node;
		switch (agg->aggfnoid) {
		case F_SUM_NUMERIC:
		case F_AVG_NUMERIC:
		case F_MIN_NUMERIC:
		case F_MAX_NUMERIC:
			return AnyDoubleNumeric(agg->args);
		default:
			return false;
		}
	}
	case T_CoalesceExpr:
		return AnyDoubleNumeric(((const CoalesceExpr *)node)->args);
	default:
		return false;
	}

	if (exprTypmod(node) >= 0) {
		return false;
	}
	if (exprType(cast_arg) == NUMERICOID) {
		return IsDoubleNumeric(cast_arg);
	}
	const char *type_name = BareNumericTypeName(exprType(cast_arg));
	return type_name && strcmp(type_name, "double") == 0;
}

/*
 * Rewrites the argument of a function that rounds a NUMERIC, if DuckDB
 * evaluates that argument as a DOUBLE. It was just written to buf, starting at
 * arg_start.
 *
 * "round(x::numeric, 2)" is the usual way to round a double precision value to
 * decimals, because Postgres has no such function for that type. Rounding the
 * DOUBLE is not the same: 0.015 is stored as slightly less than that, so DuckDB
 * rounds it to 0.01, while Postgres first turns it into the NUMERIC 0.015 and
 * gets 0.02. So we do what Postgres does and convert the value to a DECIMAL,
 * by its first 15 (DBL_DIG) digits. The result is a DECIMAL too, which keeps
 * trailing zeros like in 1.50.
 *
 * For round() the DECIMAL has the scale that the user asks for, so the
 * conversion already rounds the value, and only once. The other functions need
 * more digits than they return. A DECIMAL cannot hold NaN and infinities, so
 * those raise an error.
 */
void
pgduckdb_apply_numeric_rounding_arg(StringInfo buf, int arg_start, const FuncExpr *expr, int arg_index) {
	if (arg_index != 0) {
		return;
	}

	bool is_round = false;
	switch (expr->funcid) {
	case F_ROUND_NUMERIC:
	case F_ROUND_NUMERIC_INT4:
		is_round = true;
		break;
	case F_TRUNC_NUMERIC:
	case F_TRUNC_NUMERIC_INT4:
	case F_CEIL_NUMERIC:
	case F_CEILING_NUMERIC:
	case F_FLOOR_NUMERIC:
		break;
	default:
		return;
	}

	if (!IsDoubleNumeric((const Node *)linitial(expr->args))) {
		return;
	}

	int scale = DBL_DIG;
	if (list_length(expr->args) == 1) {
		scale = is_round ? 0 : DBL_DIG;
	} else if (IsA(lsecond(expr->args), Const) && !((const Const *)lsecond(expr->args))->constisnull) {
		int digits = DatumGetInt32(((const Const *)lsecond(expr->args))->constvalue);
		if (digits >= 0) {
			scale = Min(is_round ? digits : Max(digits, DBL_DIG), (int)duckdb::Decimal::MAX_WIDTH_DECIMAL);
		}
	}

	char *arg = pstrdup(buf->data + arg_start);
	buf->len = arg_start;
	buf->data[buf->len] = '\0';
	appendStringInfo(buf, "format('{:.%dg}', %s)::decimal(%d,%d)", DBL_DIG, arg,
	                 (int)duckdb::Decimal::MAX_WIDTH_DECIMAL, scale);
	pfree(arg);
}

/*
 * Writes a reference to a query parameter.
 *
 * DuckDB only knows the type of a parameter if it can derive it from the
 * expression around it, like in "id = $1". It can't for e.g. "SELECT $1" or
 * "id = ANY (ARRAY[$1, $2])", and then it doesn't know the result types of the
 * whole query until it's executed, but we need those to create the plan.
 * Postgres always knows the type, so we tell DuckDB with a cast. The value that
 * is passed for the parameter has that same type (see
 * ConvertPostgresParameterToDuckValue), so the cast never changes it.
 *
 * There's no cast for types that we can't pass to DuckDB, or whose exact DuckDB
 * type depends on the value.
 */
void
pgduckdb_append_parameter(StringInfo buf, const Param *param) {
	if (param->paramkind == PARAM_EXTERN) {
		auto type = pgduckdb::GetPostgresParameterDuckType(param->paramtype);
		if (type.id() != duckdb::LogicalTypeId::INVALID) {
			appendStringInfo(buf, "CAST($%d AS %s)", param->paramid, type.ToString().c_str());
			return;
		}
	}

	appendStringInfo(buf, "$%d", param->paramid);
}

/*
 * Casts the call of a function or window function that was just written to buf
 * to its Postgres result type, if that is integer or smallint.
 *
 * Many functions with such a result return a BIGINT or even an UBIGINT in
 * DuckDB, e.g. length(), strpos() and cardinality(). Postgres removes a cast to
 * the type that an expression already has while parsing, so the user can't fix
 * that with length(x)::integer. Without a cast here DuckDB does not find
 * functions and operators that only take an INTEGER, like in
 * "lpad(x, length(y), z)" and "date + length(x)", and "cardinality(x) - 5"
 * fails if its result is negative.
 *
 * Set-returning functions get no cast: they are written to the FROM clause too,
 * where a cast is a syntax error.
 */
void
pgduckdb_append_result_cast(StringInfo buf, const Node *expr) {
	if (IsA(expr, FuncExpr) && ((const FuncExpr *)expr)->funcretset) {
		return;
	}

	switch (exprType(expr)) {
	case INT2OID:
		appendStringInfoString(buf, "::smallint");
		break;
	case INT4OID:
		appendStringInfoString(buf, "::integer");
		break;
	default:
		break;
	}
}

static bool
pgduckdb_is_duckdb_subscript_type(Oid type_oid) {
	if (pgduckdb_is_unresolved_type(type_oid)) {
		return true;
	}

	if (pgduckdb_is_duckdb_row(type_oid)) {
		return true;
	}

	if (pgduckdb::DuckdbStructOid() == type_oid) {
		return true;
	}

	if (pgduckdb::DuckdbMapOid() == type_oid) {
		return true;
	}

	if (pgduckdb::DuckdbVariantOid() == type_oid) {
		return true;
	}

	return false;
}

bool
pgduckdb_var_is_duckdb_row(Var *var) {
	if (!var) {
		return false;
	}
	return pgduckdb_is_duckdb_row(var->vartype);
}

bool
pgduckdb_func_returns_duckdb_row(RangeTblFunction *rtfunc) {
	if (!rtfunc) {
		return false;
	}

	if (!IsA(rtfunc->funcexpr, FuncExpr)) {
		return false;
	}

	FuncExpr *func_expr = castNode(FuncExpr, rtfunc->funcexpr);

	return pgduckdb_is_duckdb_row(func_expr->funcresulttype);
}

/*
 * Returns NULL if the expression is a subscript on a duckdb specific type.
 * Returns the Var of the duckdb row if it is.
 */
Var *
pgduckdb_duckdb_subscript_var(Expr *expr) {
	if (!expr) {
		return NULL;
	}

	if (!IsA(expr, SubscriptingRef)) {
		return NULL;
	}

	SubscriptingRef *subscript = (SubscriptingRef *)expr;

	if (!IsA(subscript->refexpr, Var)) {
		return NULL;
	}

	Var *refexpr = (Var *)subscript->refexpr;

	if (!pgduckdb_is_duckdb_subscript_type(refexpr->vartype)) {
		return NULL;
	}

	return refexpr;
}

/*
 * pgduckdb_check_for_star_start tries to figure out if this is tle_cell
 * contains a Var that is the start of a run of Vars that should be
 * reconstructed as a star. If that's the case it sets the varno_star and
 * varattno_star of the ctx.
 */
static void
pgduckdb_check_for_star_start(StarReconstructionContext *ctx, ListCell *tle_cell) {
	TargetEntry *first_tle = (TargetEntry *)lfirst(tle_cell);

	if (!IsA(first_tle->expr, Var)) {
		/* Not a Var so we're not at the start of a run of Vars. */
		return;
	}

	Var *first_var = (Var *)first_tle->expr;

	if (first_var->varattno != 1) {
		/* If we don't have varattno 1, then we are not at a run of Vars */
		return;
	}

	/*
	 * We found a Var that could potentially be the first of a run of Vars for
	 * which we have to reconstruct the star. To check if this is indeed the
	 * case we see if we can find a duckdb.row in this list of Vars.
	 */
	int varno = first_var->varno;
	int varattno = first_var->varattno;

	do {
		TargetEntry *tle = (TargetEntry *)lfirst(tle_cell);

		if (!IsA(tle->expr, Var)) {
			/*
			 * We found the end of this run of Vars, by finding something else
			 * than a Var.
			 */
			return;
		}

		Var *var = (Var *)tle->expr;

		if (var->varno != varno) {
			/* A Var from a different RTE */
			return;
		}

		if (var->varattno != varattno) {
			/* Not a consecutive Var */
			return;
		}
		if (pgduckdb_var_is_duckdb_row(var)) {
			/*
			 * If we have a duckdb.row, then we found a run of Vars that we
			 * have to reconstruct the star for.
			 */

			ctx->varno_star = varno;
			ctx->varattno_star = first_var->varattno;
			ctx->added_current_star = false;
			return;
		}

		/* Look for the next Var in the run */
		varattno++;
	} while ((tle_cell = lnext(ctx->target_list, tle_cell)));
}

/*
 * In our DuckDB queries we sometimes want to use "SELECT *", when selecting
 * from a function like read_parquet. That way DuckDB can figure out the actual
 * columns that it should return. Sadly Postgres expands the * character from
 * the original query to a list of columns. So we need to put a star, any time
 * we want to replace duckdb.row columns with a "*" in the duckdb query.
 *
 * Since the original "*" might expand to many columns we need to remove all of
 * those, when putting a "*" back. To do so we try to find a runs of Vars from
 * the same FROM entry, aka RangeTableEntry (RTE) that we expect were created
 * with a *.
 *
 * This function returns true if we should skip writing this tle_cell to the
 * DuckDB query because it is part of a run of Vars that will be reconstructed
 * as a star.
 */
bool
pgduckdb_reconstruct_star_step(StarReconstructionContext *ctx, ListCell *tle_cell) {
	/* Detect start of a Var run that should be reconstructed to a star */
	pgduckdb_check_for_star_start(ctx, tle_cell);

	/*
	 * If we're not currently reconstructing a star we don't need to do
	 * anything.
	 */
	if (!ctx->varno_star) {
		return false;
	}

	TargetEntry *tle = (TargetEntry *)lfirst(tle_cell);

	/*
	 * Find out if this target entry is the next element in the run of Vars for
	 * the star we're currently reconstructing.
	 */
	if (tle->expr && IsA(tle->expr, Var)) {
		Var *var = castNode(Var, tle->expr);

		if (var->varno == ctx->varno_star && var->varattno == ctx->varattno_star) {
			/*
			 * We're still in the run of Vars, increment the varattno to look
			 * for the next Var on the next call.
			 */
			ctx->varattno_star++;

			/* If we already added star we skip writing this target entry */
			if (ctx->added_current_star) {
				return true;
			}

			/*
			 * If it's not a duckdb row we skip this target entry too. The way
			 * we add a single star is by expanding the first duckdb.row torget
			 * entry, which we've defined to expand to a star. So we need to
			 * skip any non duckdb.row Vars that precede the first duckdb.row.
			 */
			if (!pgduckdb_var_is_duckdb_row(var)) {
				return true;
			}

			ctx->added_current_star = true;
			return false;
		}
	}

	/*
	 * If it was not, that means we've successfully expanded this star and we
	 * should start looking for the next star start. So reset all the state
	 * used for this star reconstruction.
	 */
	ctx->varno_star = 0;
	ctx->varattno_star = 0;
	ctx->added_current_star = false;

	return false;
}

bool
pgduckdb_replace_subquery_with_view(Query *query, StringInfo buf) {
	FuncExpr *func_expr = pgduckdb::GetDuckdbViewExprFromQuery(query);
	if (!func_expr) {
		/* Not a duckdb.view query, so we don't need to do anything */
		return false;
	}

	int i = 0;
	foreach_ptr(Expr, expr, func_expr->args) {
		if (i >= 3) {
			break;
		}

		if (!IsA(expr, Const)) {
			elog(ERROR, "Expected only constant argument to the view function");
		}

		Const *const_val = castNode(Const, expr);
		if (const_val->consttype != TEXTOID) {
			elog(ERROR, "Expected text arguments to the view function, got type %s",
			     format_type_be(const_val->consttype));
		}

		if (const_val->constisnull) {
			elog(ERROR, "Expected non-NULL arguments to the view function");
		}

		if (i > 0) {
			appendStringInfoString(buf, ".");
		}
		appendStringInfoString(buf, quote_identifier(TextDatumGetCString(const_val->constvalue)));

		i++;
	}

	return true;
}

/*
 * A wrapper around pgduckdb_is_fake_type that returns -1 if the type of the
 * Const is fake, because that's the type of value that get_const_expr requires
 * in its showtype variable to never show the type.
 */
int
pgduckdb_show_type(Const *constval, int original_showtype) {
	if (pgduckdb_is_fake_type(constval->consttype)) {
		return -1;
	}

	/*
	 * DuckDB has no unknown type. Untyped constants still have it in the
	 * SELECT of an INSERT ... SELECT.
	 */
	if (constval->consttype == UNKNOWNOID) {
		return -1;
	}
	return original_showtype;
}

/*
 * Raises integer_digits and scale to what the numeric_out text of a NUMERIC
 * needs. Returns false for NaN and the infinities, which have no digits.
 */
static bool
CountNumericDigits(const char *value, size_t *integer_digits, size_t *scale) {
	/* numeric_out emits finite values in plain decimal notation: [-]digits[.digits] */
	const char *digits = value + (*value == '-');
	size_t value_integer_digits = strspn(digits, "0123456789");
	if (value_integer_digits == 0) {
		return false;
	}

	const char *end = digits + value_integer_digits;
	size_t value_scale = 0;
	if (*end == '.') {
		++end;
		value_scale = strspn(end, "0123456789");
		end += value_scale;
	}
	if (*end != '\0') {
		return false;
	}

	*integer_digits = Max(*integer_digits, value_integer_digits);
	*scale = Max(*scale, value_scale);
	return true;
}

/*
 * Returns the DuckDB type that keeps the value of an unconstrained NUMERIC
 * constant with the given number of digits.
 *
 * This is the rule DuckDB itself uses for a decimal literal: the width counts
 * all digits, including the leading zero of a value such as 0.0125, and a
 * value that needs more than 38 digits becomes a DOUBLE. That way a constant
 * that has to be quoted, e.g. because it is negative, gets the same type as
 * one that is passed as a bare literal.
 */
static const char *
NumericTypeName(size_t integer_digits, size_t scale) {
	size_t width = integer_digits + scale;
	if (width > duckdb::Decimal::MAX_WIDTH_DECIMAL) {
		return "double";
	}
	return psprintf("decimal(%zu,%zu)", width, scale);
}

/*
 * Returns the name of the type that get_const_expr casts a constant to.
 * extval is the text of the constant, as returned by its output function.
 *
 * Postgres labels a NUMERIC constant without a typmod as "numeric", which is
 * an exact type in Postgres. DuckDB reads it as DECIMAL(18,3) though, which
 * rounds the constant to three decimals and fails for more than 15 integer
 * digits. So those constants get a type that is derived from their value.
 */
const char *
pgduckdb_const_type_name(Const *constval, const char *extval) {
	if (constval->consttype == NUMERICOID && constval->consttypmod < 0) {
		size_t integer_digits = 0;
		size_t scale = 0;
		if (CountNumericDigits(extval, &integer_digits, &scale)) {
			return NumericTypeName(integer_digits, scale);
		}
	}
	return format_type_with_typemod(constval->consttype, constval->consttypmod);
}

/*
 * Returns the name of the type that an array constant is cast to, without the
 * extra dimensions that only DuckDB has in its type names.
 *
 * Like a single NUMERIC constant (see pgduckdb_const_type_name), a NUMERIC array
 * without a typmod needs a type that is derived from its values. All elements of
 * a DuckDB list have the same type, so it has to fit every one of them.
 */
static const char *
ArrayConstTypeName(const Const *constval, Oid element_type, ArrayType *array) {
	if (element_type == NUMERICOID && constval->consttypmod < 0) {
		size_t integer_digits = 0;
		size_t scale = 0;
		bool has_digits = false;

		ArrayIterator iterator = array_create_iterator(array, 0, NULL);
		Datum value;
		bool is_null;
		while (array_iterate(iterator, &value, &is_null)) {
			if (is_null) {
				continue;
			}
			has_digits = CountNumericDigits(OidOutputFunctionCall(F_NUMERIC_OUT, value), &integer_digits, &scale);
			if (!has_digits) {
				/* DuckDB has no such DECIMAL, so there's no type that would work */
				break;
			}
		}
		array_free_iterator(iterator);

		if (has_digits) {
			return psprintf("%s[]", NumericTypeName(integer_digits, scale));
		}
	}
	return format_type_with_typemod(constval->consttype, constval->consttypmod);
}

/*
 * PostgreSQL's array output syntax uses braces, while DuckDB list literals use
 * square brackets. Deconstruct array Consts and deparse their elements so the
 * generated query can be parsed by DuckDB.
 */
bool
pgduckdb_append_array_const(Const *constval, StringInfo buf, int showtype) {
	if (!constval || constval->constisnull) {
		return false;
	}

	Oid element_type = get_element_type(getBaseType(constval->consttype));
	if (!OidIsValid(element_type)) {
		return false;
	}

	ArrayType *array = DatumGetArrayTypeP(constval->constvalue);
	int ndim = ARR_NDIM(array);
	appendStringInfoChar(buf, '[');

	if (ndim > 0) {
		int slice_ndim = ndim > 1 ? ndim - 1 : 0;
		int16 element_len;
		bool element_byval;
		char element_align;
		get_typlenbyvalalign(element_type, &element_len, &element_byval, &element_align);

		ArrayIterator iterator = array_create_iterator(array, slice_ndim, NULL);
		Datum value;
		bool is_null;
		bool first = true;
		while (array_iterate(iterator, &value, &is_null)) {
			if (!first) {
				appendStringInfoString(buf, ", ");
			}
			first = false;

			Const *element;
			if (slice_ndim == 0) {
				element = makeConst(element_type, constval->consttypmod, constval->constcollid, element_len, value,
				                    is_null, element_byval);
			} else {
				element = makeConst(constval->consttype, constval->consttypmod, constval->constcollid,
				                    constval->constlen, value, is_null, constval->constbyval);
			}

			if (slice_ndim == 0) {
				char *deparsed_element = pgduckdb_deparse_expression((Node *)element, NIL, false, false);
				appendStringInfoString(buf, deparsed_element);
			} else {
				/*
				 * Array slices already form part of the outer list literal. Deparse
				 * them recursively without a type cast; otherwise DuckDB tries to
				 * cast each nested list to the scalar element type of the outer list.
				 */
				pgduckdb_append_array_const(element, buf, -1);
			}
		}

		array_free_iterator(iterator);
	}

	appendStringInfoChar(buf, ']');
	if (showtype >= 0) {
		appendStringInfo(buf, "::%s", ArrayConstTypeName(constval, element_type, array));
		/* PostgreSQL uses one array type OID for every array dimensionality, but
		 * DuckDB requires one [] suffix for each nested list dimension. */
		for (int dimension = 1; dimension < ndim; dimension++) {
			appendStringInfoString(buf, "[]");
		}
	}

	return true;
}

/*
 * Writes a BYTEA constant with an escape sequence for every byte.
 *
 * Postgres writes all bytes as one hexadecimal number, like '\x01ff'. DuckDB
 * reads such a string as a single byte that is followed by text, so for that
 * constant it would return the bytes 01 66 66. It needs '\x01\xff' instead.
 */
bool
pgduckdb_append_bytea_const(const Const *constval, StringInfo buf, int showtype) {
	if (constval->constisnull || constval->consttype != BYTEAOID) {
		return false;
	}

	bytea *value = DatumGetByteaPP(constval->constvalue);
	const unsigned char *bytes = (const unsigned char *)VARDATA_ANY(value);
	int length = VARSIZE_ANY_EXHDR(value);

	appendStringInfoChar(buf, '\'');
	for (int i = 0; i < length; i++) {
		appendStringInfo(buf, "\\x%02x", bytes[i]);
	}
	appendStringInfoChar(buf, '\'');
	if (showtype >= 0) {
		appendStringInfoString(buf, "::bytea");
	}
	return true;
}

bool
pgduckdb_subscript_has_custom_alias(Plan *plan, List *rtable, Var *subscript_var, char *colname) {
	/* The first bit of this logic is taken from get_variable() */
	int varno;
	int varattno;

	/*
	 * If we have a syntactic referent for the Var, and we're working from a
	 * parse tree, prefer to use the syntactic referent.  Otherwise, fall back
	 * on the semantic referent.  (See comments in get_variable().)
	 */
	if (subscript_var->varnosyn > 0 && plan == NULL) {
		varno = subscript_var->varnosyn;
		varattno = subscript_var->varattnosyn;
	} else {
		varno = subscript_var->varno;
		varattno = subscript_var->varattno;
	}

	RangeTblEntry *rte = rt_fetch(varno, rtable);

	/* Custom code starts here */
	char *original_column = strVal(list_nth(rte->eref->colnames, varattno - 1));

	return strcmp(original_column, colname) != 0;
}

/*
 * Subscript expressions that index into the duckdb.row type need to be changed
 * to regular column references in the DuckDB query. The main reason we do this
 * is so that DuckDB generates nicer column names, i.e. without the square
 * brackets: "mycolumn" instead of "r['mycolumn']"
 */
SubscriptingRef *
pgduckdb_strip_first_subscript(SubscriptingRef *sbsref, StringInfo buf) {
	if (!IsA(sbsref->refexpr, Var)) {
		return sbsref;
	}

	if (!pgduckdb_var_is_duckdb_row((Var *)sbsref->refexpr)) {
		return sbsref;
	}

	Assert(sbsref->refupperindexpr);
	Oid typoutput;
	bool typIsVarlena;
	Const *constval = castNode(Const, linitial(sbsref->refupperindexpr));
	getTypeOutputInfo(constval->consttype, &typoutput, &typIsVarlena);

	char *extval = OidOutputFunctionCall(typoutput, constval->constvalue);

	appendStringInfo(buf, ".%s", quote_identifier(extval));

	/*
	 * If there are any additional subscript expressions we should output them.
	 * Subscripts can be used in duckdb to index into arrays or json objects.
	 * It's fine if this results in an empty List, because printSubscripts
	 * handles that case correctly.
	 */
	SubscriptingRef *shorter_sbsref = (SubscriptingRef *)copyObjectImpl(sbsref);
	/* strip the first subscript from the list */
	shorter_sbsref->refupperindexpr = list_delete_first(shorter_sbsref->refupperindexpr);
	if (shorter_sbsref->reflowerindexpr) {
		shorter_sbsref->reflowerindexpr = list_delete_first(shorter_sbsref->reflowerindexpr);
	}
	return shorter_sbsref;
}

/*
 * Writes the refname to the buf in a way that results in the correct output
 * for the duckdb.row type.
 *
 * Returns the "attname" that should be passed back to the caller of
 * get_variable().
 */
char *
pgduckdb_write_row_refname(StringInfo buf, char *refname, bool is_top_level) {
	appendStringInfoString(buf, quote_identifier(refname));

	if (is_top_level) {
		/*
		 * If the duckdb.row is at the top level target list of a select, then
		 * we want to generate r.*, to unpack all the columns instead of
		 * returning a STRUCT from the query.
		 *
		 * Since we use .* there is no attname.
		 */
		appendStringInfoString(buf, ".*");
		return NULL;
	}

	/*
	 * In any other case, we want to simply use the alias of the TargetEntry.
	 */
	return refname;
}

/*
 * Given a postgres schema name, this returns a list of two elements: the first
 * is the DuckDB database name and the second is the duckdb schema name. These
 * are not escaped yet.
 */
List *
pgduckdb_db_and_schema(const char *postgres_schema_name, const char *duckdb_table_am_name) {
	if (duckdb_table_am_name == nullptr) {
		return list_make2((void *)"pgduckdb", (void *)postgres_schema_name);
	}

	if (strcmp("duckdb", duckdb_table_am_name) != 0) {
		return list_make2((void *)duckdb_table_am_name, (void *)postgres_schema_name);
	}

	if (strcmp("pg_temp", postgres_schema_name) == 0) {
		return list_make2((void *)"pg_temp", (void *)"main");
	}

	if (strcmp("public", postgres_schema_name) == 0) {
		/* Use the "main" schema in DuckDB for tables in the public schema in Postgres */
		auto dbname = pgduckdb::DuckDBManager::Get().GetDefaultDBName().c_str();
		return list_make2((void *)dbname, (void *)"main");
	}

	/* These are MotherDuck tables, so we need credentials to access them */
	if (!pgduckdb::IsMotherDuckEnabled()) {
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
		         errmsg("MotherDuck tables cannot be accessed without MotherDuck credentials"),
		         errhint("Configure MotherDuck credentials for this user using: CREATE USER MAPPING FOR CURRENT_USER "
		                 "SERVER motherduck OPTIONS (token '<your token>');")));
	}

	if (!pgduckdb::IsDuckdbSchemaName(postgres_schema_name)) {
		auto dbname = pgduckdb::DuckDBManager::Get().GetDefaultDBName().c_str();
		return list_make2((void *)dbname, (void *)postgres_schema_name);
	}

	StringInfoData db_name;
	StringInfoData schema_name;
	initStringInfo(&db_name);
	initStringInfo(&schema_name);
	const char *saveptr = &postgres_schema_name[4];
	const char *dollar;

	while ((dollar = strchr(saveptr, '$'))) {
		appendBinaryStringInfo(&db_name, saveptr, dollar - saveptr);
		saveptr = dollar + 1;
		if (saveptr[0] == '\0') {
			elog(ERROR, "Schema name is invalid");
		}

		if (saveptr[0] == '$') {
			appendStringInfoChar(&db_name, '$');
		} else {
			break;
		}
	}

	if (!dollar) {
		appendStringInfoString(&db_name, saveptr);
		return list_make2((void *)db_name.data, (char *)"main");
	}

	while ((dollar = strchr(saveptr, '$'))) {
		appendBinaryStringInfo(&schema_name, saveptr, dollar - saveptr);
		saveptr = dollar + 1;

		if (saveptr[0] == '$') {
			appendStringInfoChar(&schema_name, '$');
		} else {
			break;
		}
	}
	appendStringInfoString(&schema_name, saveptr);

	return list_make2(db_name.data, schema_name.data);
}

/*
 * Returns the fully qualified DuckDB database and schema. The schema and
 * database are quoted if necessary.
 */
const char *
pgduckdb_db_and_schema_string(const char *postgres_schema_name, const char *duckdb_table_am_name) {
	List *db_and_schema = pgduckdb_db_and_schema(postgres_schema_name, duckdb_table_am_name);
	const char *db_name = (const char *)linitial(db_and_schema);
	const char *schema_name = (const char *)lsecond(db_and_schema);
	return psprintf("%s.%s", quote_identifier(db_name), quote_identifier(schema_name));
}

/*
 * generate_relation_name computes the fully qualified name of the relation in
 * DuckDB for the specified Postgres OID. This includes the DuckDB database name
 * too.
 */
char *
pgduckdb_relation_name(Oid relation_oid) {
	/*
	 * DuckDB foreign tables don't exist in the DuckDB catalog. We read them
	 * with a subquery that calls the DuckDB table function that they are
	 * defined with.
	 */
	if (pgduckdb::pgduckdb_is_foreign_relation(relation_oid)) {
		return pgduckdb::ForeignTableSubquery(relation_oid);
	}

	HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(relation_oid));
	if (!HeapTupleIsValid(tp))
		elog(ERROR, "cache lookup failed for relation %u", relation_oid);
	Form_pg_class relation = (Form_pg_class)GETSTRUCT(tp);
	const char *relname = NameStr(relation->relname);
	const char *postgres_schema_name = get_namespace_name_or_temp(relation->relnamespace);
	const char *duckdb_table_am_name = pgduckdb::DuckdbTableAmGetName(relation_oid);

	const char *db_and_schema = pgduckdb_db_and_schema_string(postgres_schema_name, duckdb_table_am_name);

	char *result = psprintf("%s.%s", db_and_schema, quote_identifier(relname));

	ReleaseSysCache(tp);

	return result;
}

/*
 * Postgres checks the privileges of the tables of a query when it starts to
 * execute the plan. The plan of a DuckDB query does not have the tables of the
 * query in it, so that check never sees them. For a Postgres table that's fine,
 * because DuckDB reads it with a Postgres query of its own, which is checked.
 * A DuckDB foreign table is read by DuckDB alone, so we check it here, the same
 * way as Postgres does: with the privileges and the user that the parser and
 * the rewriter recorded for the range table entry, which is the owner of the
 * view for a table that is read through a view.
 */
static void
CheckForeignTablePrivileges(Query *query, RangeTblEntry *rte) {
#if PG_VERSION_NUM >= 160000
	if (rte->perminfoindex == 0) {
		return;
	}
	bool allowed = ExecCheckOneRelPerms(getRTEPermissionInfo(query->rteperminfos, rte));
#else
	(void)query;
	bool allowed = ExecCheckRTEPerms(rte);
#endif
	if (!allowed) {
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_FOREIGN_TABLE, get_rel_name(rte->relid));
	}
}

/*
 * Prepares the DuckDB foreign tables of a query for being deparsed, see
 * pgduckdb_relation_name for how that is done. This is called for every query
 * that is sent to DuckDB, before planning and again when the execution starts.
 *
 * The privileges of the tables are checked.
 *
 * Locking the rows of a foreign table is refused. DuckDB has no FOR UPDATE
 * and FOR SHARE clauses, so the query would fail there with a syntax error.
 *
 * A foreign table is deparsed as a subquery, which needs an alias, and columns
 * that are qualified with the name of the table can only be resolved if that
 * alias is the name of the table. Postgres only prints an alias for a table if
 * the RTE has one, so we give every RTE of a DuckDB foreign table that lacks
 * an alias one that matches its name. For Postgres that's the same query.
 *
 * Postgres prints ONLY in front of a table that is read without its children.
 * A DuckDB foreign table cannot have children and DuckDB does not know the
 * keyword, so we mark the table as read with its children.
 */
static bool
PrepareForeignTables(Node *node, void *context) {
	if (node == NULL) {
		return false;
	}

	if (IsA(node, Query)) {
		Query *query = (Query *)node;
		foreach_node(RowMarkClause, row_mark, query->rowMarks) {
			RangeTblEntry *rte = rt_fetch(row_mark->rti, query->rtable);
			if (rte->rtekind == RTE_RELATION && pgduckdb::pgduckdb_is_foreign_relation(rte->relid)) {
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("cannot lock rows in DuckDB foreign table \"%s\"", get_rel_name(rte->relid))));
			}
		}

		foreach_node(RangeTblEntry, rte, query->rtable) {
			if (rte->rtekind != RTE_RELATION || !pgduckdb::pgduckdb_is_foreign_relation(rte->relid)) {
				continue;
			}

			CheckForeignTablePrivileges(query, rte);

			if (rte->alias == NULL) {
				rte->alias = makeAlias(rte->eref->aliasname, NIL);
			}
			rte->inh = true;
		}

#if PG_VERSION_NUM >= 160000
		return query_tree_walker(query, PrepareForeignTables, context, 0);
#else
		return query_tree_walker(query, (bool (*)())((void *)PrepareForeignTables), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, PrepareForeignTables, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)PrepareForeignTables), context);
#endif
}

/*
 * pgduckdb_get_querydef returns the definition of a given query in DuckDB
 * syntax. This definition includes the query's SQL string, but does not
 * include the query's parameters.
 *
 * It's a small wrapper around pgduckdb_pg_get_querydef_internal to ensure that
 * dates are always formatted in ISO format (which is the only format that
 * DuckDB understands). The reason this is not part of
 * pgduckdb_pg_get_querydef_internal is because we want to avoid changing that
 * vendored in function as much as possible to keep updates easy.
 *
 * Apart from that it also sets the outermost_query variable to true, which we
 * use in get_target_list to determine if we're processing the outermost
 * targetlist or not.
 */
char *
pgduckdb_get_querydef(Query *query) {
	outermost_query = true;
	PrepareForeignTables((Node *)query, NULL);
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("DateStyle", "ISO, YMD", PGC_USERSET, PGC_S_SESSION);
	char *result = pgduckdb_pg_get_querydef_internal(query, false);
	AtEOXact_GUC(false, save_nestlevel);
	return result;
}

/*
 * pgduckdb_get_tabledef returns the definition of a given table. This
 * definition includes table's schema, default column values, not null and check
 * constraints. The definition does not include constraints that trigger index
 * creations; specifically, unique and primary key constraints are excluded.
 *
 * TODO: Add support indexes, primary keys and unique constraints.
 *
 * This function is inspired by the pg_get_tableschemadef_string function in
 * the following patch that I (Jelte) submitted to Postgres in 2023:
 * https://www.postgresql.org/message-id/CAGECzQSqdDHO_s8=CPTb2+4eCLGUscdh=KjYGTunhvrwcC7ZSQ@mail.gmail.com
 */
char *
pgduckdb_get_tabledef(Oid relation_oid) {
	Relation relation = relation_open(relation_oid, AccessShareLock);
	const char *relation_name = pgduckdb_relation_name(relation_oid);
	const char *postgres_schema_name = get_namespace_name_or_temp(relation->rd_rel->relnamespace);
	const char *duckdb_table_am_name = pgduckdb::DuckdbTableAmGetName(relation->rd_tableam);
	const char *db_and_schema = pgduckdb_db_and_schema_string(postgres_schema_name, duckdb_table_am_name);

	StringInfoData buffer;
	initStringInfo(&buffer);

	if (relation->rd_rel->relkind == RELKIND_PARTITIONED_TABLE) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("Using duckdb as a table access method on a partitioned table is not supported")));
	} else if (relation->rd_rel->relkind != RELKIND_RELATION) {
		elog(ERROR, "Only regular tables are supported in DuckDB");
	}

	if (relation->rd_rel->relispartition) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DuckDB tables cannot be used as a partition")));
	}

	appendStringInfo(&buffer, "CREATE SCHEMA IF NOT EXISTS %s; ", db_and_schema);

	appendStringInfoString(&buffer, "CREATE ");

	if (relation->rd_rel->relpersistence == RELPERSISTENCE_TEMP) {
		// allowed
	} else if (relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT) {
		elog(ERROR, "Only TEMP and non-UNLOGGED tables are supported in DuckDB");
	} else if (relation->rd_rel->relowner != pgduckdb::MotherDuckPostgresUserOid()) {
		elog(ERROR, "MotherDuck tables must be owned by the duckb.postgres_role");
	}

	appendStringInfo(&buffer, "TABLE %s (", relation_name);

	if (list_length(RelationGetFKeyList(relation)) > 0) {
		elog(ERROR, "DuckDB tables do not support foreign keys");
	}

	List *relation_context = pgduckdb_deparse_context_for(relation_name, relation_oid);

	/*
	 * Iterate over the table's columns. If a particular column is not dropped
	 * and is not inherited from another table, print the column's name and
	 * its formatted type.
	 */
	TupleDesc tuple_descriptor = RelationGetDescr(relation);
	TupleConstr *tuple_constraints = tuple_descriptor->constr;
	AttrDefault *default_value_list = tuple_constraints ? tuple_constraints->defval : NULL;

	bool first_column_printed = false;
	AttrNumber default_value_index = 0;
	for (int i = 0; i < tuple_descriptor->natts; i++) {
		Form_pg_attribute column = TupleDescAttr(tuple_descriptor, i);

		if (column->attisdropped) {
			continue;
		}

		const char *column_name = NameStr(column->attname);

		/*
		 * Check that this type is known by DuckDB, and throw the appropriate
		 * error otherwise. This is particularly important for NUMERIC without
		 * precision specified. Because that means something very different in
		 * Postgres
		 */
		auto duck_type = pgduckdb::ConvertPostgresToDuckColumnType(column);
		pgduckdb::GetPostgresDuckDBType(duck_type, true);

		const char *column_type_name = format_type_with_typemod(column->atttypid, column->atttypmod);

		if (first_column_printed) {
			appendStringInfoString(&buffer, ", ");
		}
		first_column_printed = true;

		appendStringInfo(&buffer, "%s ", quote_identifier(column_name));
		appendStringInfoString(&buffer, column_type_name);

		if (column->attcompression) {
			elog(ERROR, "Column compression is not supported in DuckDB");
		}

		if (column->attidentity) {
			elog(ERROR, "Identity columns are not supported in DuckDB");
		}

		/* if this column has a default value, append the default value */
		if (column->atthasdef) {
			Assert(tuple_constraints != NULL);
			Assert(default_value_list != NULL);

			AttrDefault *default_value = &(default_value_list[default_value_index]);
			default_value_index++;

			Assert(default_value->adnum == (i + 1));
			Assert(default_value_index <= tuple_constraints->num_defval);

			/*
			 * convert expression to node tree, and prepare deparse
			 * context
			 */
			Node *default_node = (Node *)stringToNode(default_value->adbin);

			/* deparse default value string */
			char *default_string = pgduckdb_deparse_expression(default_node, relation_context, false, false);

			/*
			 * DuckDB does not support STORED generated columns, it does
			 * support VIRTUAL generated columns though. Howevever, Postgres
			 * currently does not support those, so for now there's no overlap
			 * in generated column support between the two databases.
			 */
			if (!column->attgenerated) {
				appendStringInfo(&buffer, " DEFAULT %s", default_string);
			} else if (column->attgenerated == ATTRIBUTE_GENERATED_STORED) {
				elog(ERROR, "DuckDB does not support STORED generated columns");
			} else {
				elog(ERROR, "Unkown generated column type");
			}
		}

		/* if this column has a not null constraint, append the constraint */
		if (column->attnotnull) {
			appendStringInfoString(&buffer, " NOT NULL");
		}

		/*
		 * XXX: default collation is actually probably not supported by
		 * DuckDB, unless it's C or POSIX. But failing unless people
		 * provide C or POSIX seems pretty annoying. How should we handle
		 * this?
		 */
		Oid collation = column->attcollation;
		if (collation != InvalidOid && collation != DEFAULT_COLLATION_OID && !pgduckdb::pg::IsCLocale(collation)) {
			elog(ERROR, "DuckDB does not support column collations");
		}
	}

	/*
	 * Now check if the table has any constraints. If it does, set the number
	 * of check constraints here. Then iterate over all check constraints and
	 * print them.
	 */
	AttrNumber constraint_count = tuple_constraints ? tuple_constraints->num_check : 0;
	ConstrCheck *check_constraint_list = tuple_constraints ? tuple_constraints->check : NULL;

	for (AttrNumber i = 0; i < constraint_count; i++) {
		ConstrCheck *check_constraint = &(check_constraint_list[i]);

		/* convert expression to node tree, and prepare deparse context */
		Node *check_node = (Node *)stringToNode(check_constraint->ccbin);

		/* deparse check constraint string */
		char *check_string = pgduckdb_deparse_expression(check_node, relation_context, false, false);

		/* if an attribute or constraint has been printed, format properly */
		if (first_column_printed || i > 0) {
			appendStringInfoString(&buffer, ", ");
		}

		appendStringInfo(&buffer, "CONSTRAINT %s CHECK ", quote_identifier(check_constraint->ccname));

		appendStringInfoString(&buffer, "(");
		appendStringInfoString(&buffer, check_string);
		appendStringInfoString(&buffer, ")");
	}

	/* close create table's outer parentheses */
	appendStringInfoString(&buffer, ")");

	if (!pgduckdb::IsDuckdbTableAm(relation->rd_tableam)) {
		/* Shouldn't happen but seems good to check anyway */
		elog(ERROR, "Only a table with the DuckDB can be stored in DuckDB, %d %d", relation->rd_rel->relam,
		     pgduckdb::DuckdbTableAmOid());
	}

	if (relation->rd_options) {
		elog(ERROR, "Storage options are not supported in DuckDB");
	}

	relation_close(relation, AccessShareLock);

	return buffer.data;
}

char *
pgduckdb_get_viewdef(const ViewStmt *stmt, const char *postgres_schema_name, const char *view_name,
                     const char *duckdb_query_string) {
	StringInfoData buffer;
	initStringInfo(&buffer);

	const char *db_and_schema = pgduckdb_db_and_schema_string(postgres_schema_name, "duckdb");
	appendStringInfo(&buffer, "CREATE SCHEMA IF NOT EXISTS %s; ", db_and_schema);

	appendStringInfoString(&buffer, "CREATE ");
	if (stmt->replace) {
		appendStringInfoString(&buffer, "OR REPLACE ");
	}
	appendStringInfo(&buffer, "VIEW %s.%s", db_and_schema, quote_identifier(view_name));
	if (stmt->aliases) {
		appendStringInfoChar(&buffer, '(');
		bool first = true;
#if PG_VERSION_NUM >= 150000
		foreach_node(String, alias, stmt->aliases) {
#else
		foreach_ptr(Value, alias, stmt->aliases) {
#endif
			if (!first) {
				appendStringInfoString(&buffer, ", ");
			} else {
				first = false;
			}

			appendStringInfoString(&buffer, quote_identifier(strVal(alias)));
		}
		appendStringInfoChar(&buffer, ')');
	}
	appendStringInfo(&buffer, " AS %s;", duckdb_query_string);
	return buffer.data;
}

/*
 * Take a raw CHECK constraint expression and convert it to a cooked format
 * ready for storage.
 *
 * Parse state must be set up to recognize any vars that might appear
 * in the expression.
 *
 * Vendored in from src/backend/catalog/heap.c
 */
static Node *
cookConstraint(ParseState *pstate, Node *raw_constraint, char *relname) {
	Node *expr;

	/*
	 * Transform raw parsetree to executable expression.
	 */
	expr = transformExpr(pstate, raw_constraint, EXPR_KIND_CHECK_CONSTRAINT);

	/*
	 * Make sure it yields a boolean result.
	 */
	expr = coerce_to_boolean(pstate, expr, "CHECK");

	/*
	 * Take care of collations.
	 */
	assign_expr_collations(pstate, expr);

	/*
	 * Make sure no outside relations are referred to (this is probably dead
	 * code now that add_missing_from is history).
	 */
	if (list_length(pstate->p_rtable) != 1)
		ereport(ERROR, (errcode(ERRCODE_INVALID_COLUMN_REFERENCE),
		                errmsg("only table \"%s\" can be referenced in check constraint", relname)));

	return expr;
}

char *
pgduckdb_get_rename_relationdef(Oid relation_oid, RenameStmt *rename_stmt) {
	if (rename_stmt->renameType != OBJECT_TABLE && rename_stmt->renameType != OBJECT_VIEW &&
	    rename_stmt->renameType != OBJECT_COLUMN) {
		elog(ERROR, "Only renaming tables and columns is supported in DuckDB");
	}

	Relation relation = relation_open(relation_oid, AccessShareLock);
	Assert(pgduckdb::IsDuckdbTable(relation) || pgduckdb::IsMotherDuckView(relation));

	const char *postgres_schema_name = get_namespace_name_or_temp(relation->rd_rel->relnamespace);
	const char *db_and_schema = pgduckdb_db_and_schema_string(postgres_schema_name, "duckdb");
	const char *old_table_name = psprintf("%s.%s", db_and_schema, quote_identifier(rename_stmt->relation->relname));

	const char *relation_type = "TABLE";
	if (relation->rd_rel->relkind == RELKIND_VIEW) {
		relation_type = "VIEW";
	}

	StringInfoData buffer;
	initStringInfo(&buffer);

	if (rename_stmt->subname) {
		appendStringInfo(&buffer, "ALTER %s %s RENAME COLUMN %s TO %s;", relation_type, old_table_name,
		                 quote_identifier(rename_stmt->subname), quote_identifier(rename_stmt->newname));

	} else {
		appendStringInfo(&buffer, "ALTER %s %s RENAME TO %s;", relation_type, old_table_name,
		                 quote_identifier(rename_stmt->newname));
	}

	relation_close(relation, AccessShareLock);

	return buffer.data;
}

/*
 * pgduckdb_get_alter_tabledef returns the DuckDB version of an ALTER TABLE
 * command for the given table.
 *
 * TODO: Add support indexes
 */
char *
pgduckdb_get_alter_tabledef(Oid relation_oid, AlterTableStmt *alter_stmt) {
	Relation relation = relation_open(relation_oid, AccessShareLock);
	const char *relation_name = pgduckdb_relation_name(relation_oid);

	StringInfoData buffer;
	initStringInfo(&buffer);

	if (get_rel_relkind(relation_oid) != RELKIND_RELATION) {
		elog(ERROR, "Only regular tables are supported in DuckDB");
	}

	if (list_length(RelationGetFKeyList(relation)) > 0) {
		elog(ERROR, "DuckDB tables do not support foreign keys");
	}

	List *relation_context = pgduckdb_deparse_context_for(relation_name, relation_oid);
	ParseState *pstate = make_parsestate(NULL);
	ParseNamespaceItem *nsitem = addRangeTableEntryForRelation(pstate, relation, AccessShareLock, NULL, false, true);
	addNSItemToQuery(pstate, nsitem, true, true, true);

	foreach_node(AlterTableCmd, cmd, alter_stmt->cmds) {
		/*
		 * DuckDB does not support doing multiple ALTER TABLE commands in
		 * one statement, so we split them up.
		 */
		appendStringInfo(&buffer, "ALTER TABLE %s ", relation_name);

		switch (cmd->subtype) {
		case AT_AddColumn: {
			ColumnDef *col = castNode(ColumnDef, cmd->def);
			TupleDesc tupdesc = BuildDescForRelation(list_make1(col));
			Form_pg_attribute attribute = TupleDescAttr(tupdesc, 0);
			const char *column_fq_type = format_type_with_typemod(attribute->atttypid, attribute->atttypmod);

			appendStringInfo(&buffer, "ADD COLUMN %s %s", quote_identifier(col->colname), column_fq_type);
			foreach_node(Constraint, constraint, col->constraints) {
				switch (constraint->contype) {
				case CONSTR_NULL: {
					appendStringInfoString(&buffer, " NULL");
					break;
				}
				case CONSTR_NOTNULL: {
					appendStringInfoString(&buffer, " NOT NULL");
					break;
				}
				case CONSTR_DEFAULT: {
					if (constraint->raw_expr) {
						auto expr = cookDefault(pstate, constraint->raw_expr, attribute->atttypid, attribute->atttypmod,
						                        col->colname, attribute->attgenerated);
						char *default_string = pgduckdb_deparse_expression(expr, relation_context, false, false);
						appendStringInfo(&buffer, " DEFAULT %s", default_string);
					}
					break;
				}
				case CONSTR_CHECK: {
					appendStringInfo(&buffer, "CHECK ");

					auto expr = cookConstraint(pstate, constraint->raw_expr, RelationGetRelationName(relation));

					char *check_string = pgduckdb_deparse_expression(expr, relation_context, false, false);

					appendStringInfo(&buffer, "(%s); ", check_string);
					break;
				}
				case CONSTR_PRIMARY: {
					appendStringInfoString(&buffer, " PRIMARY KEY");
					break;
				}
				case CONSTR_UNIQUE: {
					appendStringInfoString(&buffer, " UNIQUE");
					break;
				}
				default:
					elog(ERROR, "pg_duckdb does not support this ALTER TABLE yet");
				}
			}

			if (col->collClause || col->collOid != InvalidOid) {
				elog(ERROR, "Column collations are not supported in DuckDB");
			}

			appendStringInfoString(&buffer, "; ");
			break;
		}

		case AT_AlterColumnType: {
			const char *column_name = cmd->name;
			ColumnDef *col = castNode(ColumnDef, cmd->def);
			TupleDesc tupdesc = BuildDescForRelation(list_make1(col));
			Form_pg_attribute attribute = TupleDescAttr(tupdesc, 0);
			const char *column_fq_type = format_type_with_typemod(attribute->atttypid, attribute->atttypmod);
			/* TODO: Disallow after SET DEFAULT/ADD CHECK CONSTRAINTin the same ALTER command */

			appendStringInfo(&buffer, "ALTER COLUMN %s TYPE %s; ", quote_identifier(column_name), column_fq_type);
			break;
		}

		case AT_DropColumn: {
			appendStringInfo(&buffer, "DROP COLUMN %s", quote_identifier(cmd->name));

			/* Add CASCADE or RESTRICT if specified */
			if (cmd->behavior == DROP_CASCADE) {
				appendStringInfoString(&buffer, " CASCADE");
			} else if (cmd->behavior == DROP_RESTRICT) {
				appendStringInfoString(&buffer, " RESTRICT");
			}

			appendStringInfoString(&buffer, "; ");
			break;
		}

		case AT_ColumnDefault: {
			const char *column_name = cmd->name;
			TupleDesc tupdesc = RelationGetDescr(relation);
			Form_pg_attribute attribute = pgduckdb::pg::GetAttributeByName(tupdesc, column_name);
			if (!attribute) {
				elog(ERROR, "Column %s not found in table %s", column_name, relation_name);
			}

			appendStringInfo(&buffer, "ALTER COLUMN %s ", quote_identifier(cmd->name));

			if (cmd->def) {
				auto expr = cookDefault(pstate, cmd->def, attribute->atttypid, attribute->atttypmod, column_name,
				                        attribute->attgenerated);
				char *default_string = pgduckdb_deparse_expression(expr, relation_context, false, false);
				appendStringInfo(&buffer, "SET DEFAULT %s; ", default_string);
			} else {
				appendStringInfoString(&buffer, "DROP DEFAULT; ");
			}
			break;
		}

		case AT_DropNotNull: {
			appendStringInfo(&buffer, "ALTER COLUMN %s DROP NOT NULL; ", quote_identifier(cmd->name));
			break;
		}

		case AT_SetNotNull: {
			appendStringInfo(&buffer, "ALTER COLUMN %s SET NOT NULL; ", quote_identifier(cmd->name));
			break;
		}

		case AT_AddConstraint: {
			Constraint *constraint = castNode(Constraint, cmd->def);

			appendStringInfoString(&buffer, "ADD ");

			switch (constraint->contype) {
			case CONSTR_CHECK: {
				appendStringInfo(&buffer, "CONSTRAINT %s CHECK ",
				                 quote_identifier(constraint->conname ? constraint->conname : ""));

				auto expr = cookConstraint(pstate, constraint->raw_expr, RelationGetRelationName(relation));

				char *check_string = pgduckdb_deparse_expression(expr, relation_context, false, false);

				appendStringInfo(&buffer, "(%s); ", check_string);
				break;
			}

			case CONSTR_PRIMARY: {
				appendStringInfoString(&buffer, "PRIMARY KEY (");
				ListCell *cell;
				bool first = true;
				foreach (cell, constraint->keys) {
					char *key = strVal(lfirst(cell));
					if (!first) {
						appendStringInfoString(&buffer, ", ");
					}
					appendStringInfoString(&buffer, quote_identifier(key));
					first = false;
				}
				appendStringInfoString(&buffer, "); ");
				break;
			}

			case CONSTR_UNIQUE: {
				appendStringInfoString(&buffer, "UNIQUE (");
				ListCell *ucell;
				bool ufirst = true;
				foreach (ucell, constraint->keys) {
					char *key = strVal(lfirst(ucell));
					if (!ufirst) {
						appendStringInfoString(&buffer, ", ");
					}
					appendStringInfoString(&buffer, quote_identifier(key));
					ufirst = false;
				}
				appendStringInfoString(&buffer, "); ");
				break;
			}

			default: {
				elog(ERROR, "DuckDB does not support this constraint type");
				break;
			}
			}
			break;
		}

		case AT_DropConstraint: {
			appendStringInfo(&buffer, "DROP CONSTRAINT %s", quote_identifier(cmd->name));

			/* Add CASCADE or RESTRICT if specified */
			if (cmd->behavior == DROP_CASCADE) {
				appendStringInfoString(&buffer, " CASCADE");
			} else if (cmd->behavior == DROP_RESTRICT) {
				appendStringInfoString(&buffer, " RESTRICT");
			}

			appendStringInfoString(&buffer, "; ");
			break;
		}

		case AT_SetRelOptions:
		case AT_ResetRelOptions: {
			List *options = (List *)cmd->def;
			bool is_set = (cmd->subtype == AT_SetRelOptions);

			if (is_set) {
				appendStringInfoString(&buffer, "SET (");
			} else {
				appendStringInfoString(&buffer, "RESET (");
			}

			ListCell *cell;
			bool first = true;
			foreach (cell, options) {
				DefElem *def = (DefElem *)lfirst(cell);
				if (!first) {
					appendStringInfoString(&buffer, ", ");
				}

				appendStringInfoString(&buffer, quote_identifier(def->defname));

				if (is_set && def->arg) {
					char *val = NULL;
					if (IsA(def->arg, String)) {
						val = strVal(def->arg);
						appendStringInfo(&buffer, " = %s", quote_literal_cstr(val));
					} else if (IsA(def->arg, Integer)) {
						val = psprintf("%d", intVal(def->arg));
						appendStringInfo(&buffer, " = %s", val);
					} else {
						elog(ERROR, "Unsupported option value type");
					}
				}

				first = false;
			}

			appendStringInfoString(&buffer, "); ");
			break;
		}

		default:
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("DuckDB does not support this ALTER TABLE command")));
		}
	}
	relation_close(relation, AccessShareLock);

	return buffer.data;
}

/*
 * Recursively check Const, Var and Param nodes for handling more complex DEFAULT clauses
 */
bool
pgduckdb_is_not_default_expr(Node *node, void *context) {
	if (node == NULL) {
		return false;
	}

	if (IsA(node, Var) || IsA(node, Param)) {
		return true;
	} else if (IsA(node, Const)) {
		/* If location is -1, it comes from the DEFAULT clause */
		Const *con = (Const *)node;
		if (con->location != -1) {
			return true;
		}
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, pgduckdb_is_not_default_expr, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)pgduckdb_is_not_default_expr), context);
#endif
}

/*
 * Checks if the columns that are produced by the source of an INSERT, a SELECT
 * or a multi-row VALUES, differ from the expressions that are assigned to the
 * target columns. DuckDB matches the two by position, but the Postgres rewriter
 * sorts the target list in the order of the table columns, while the source
 * keeps the order in which the user wrote the columns. The parser also replaces
 * references to untyped constants and parameters in the source by a copy of
 * them, so these do not tell which source column they come from.
 */
bool
pgduckdb_insert_source_needs_reorder(List *exprs, RangeTblEntry *source_rte) {
	AttrNumber attno = 0;

	foreach_ptr(Node, expr, exprs) {
		Node *source_expr = strip_implicit_coercions(expr);

		attno++;
		if (!IsA(source_expr, Var) || castNode(Var, source_expr)->varattno != attno) {
			return true;
		}
	}

	return attno != list_length(source_rte->eref->colnames);
}

bool
is_system_sampling(const char *tsm_name, int num_args) {
	return (pg_strcasecmp(tsm_name, "system") == 0) && (num_args == 1);
}

bool
is_bernoulli_sampling(const char *tsm_name, int num_args) {
	return (pg_strcasecmp(tsm_name, "bernoulli") == 0) && (num_args == 1);
}

void
pgduckdb_add_tablesample_percent(const char *tsm_name, StringInfo buf, int num_args) {
	if (!(is_system_sampling(tsm_name, num_args) || is_bernoulli_sampling(tsm_name, num_args))) {
		return;
	}
	appendStringInfoChar(buf, '%');
}

/*
DuckDB doesn't use an escape character in LIKE expressions by default.
Cf.
https://github.com/duckdb/duckdb/blob/12183c444dd729daad5cb463e59f3112a806a88b/src/function/scalar/string/like.cpp#L152

So when converting the PG Query to string, we force the escape
character (`\`) using the `xxx_escape` functions
*/

struct PGDuckDBGetOperExprContext {
	const char *pg_op_name;
	const char *duckdb_op_name;
	const char *escape_pattern;
	bool is_likeish_op;
	bool is_negated;
	bool is_date_difference;
};

static bool
IsIntegerType(Oid type_oid) {
	return type_oid == INT2OID || type_oid == INT4OID || type_oid == INT8OID;
}

void *
pg_duckdb_get_oper_expr_make_ctx(const char *op_name, Node **arg1, Node **arg2) {
	auto ctx = (PGDuckDBGetOperExprContext *)palloc0(sizeof(PGDuckDBGetOperExprContext));
	ctx->pg_op_name = op_name;
	ctx->is_likeish_op = false;
	ctx->is_negated = false;
	ctx->escape_pattern = "'\\'";

	if (AreStringEqual(op_name, "~~")) {
		ctx->duckdb_op_name = "LIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = false;
	} else if (AreStringEqual(op_name, "~~*")) {
		ctx->duckdb_op_name = "ILIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = false;
	} else if (AreStringEqual(op_name, "!~~")) {
		ctx->duckdb_op_name = "LIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = true;
	} else if (AreStringEqual(op_name, "!~~*")) {
		ctx->duckdb_op_name = "ILIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = true;
	} else if (AreStringEqual(op_name, "/") && IsIntegerType(exprType(*arg1)) && IsIntegerType(exprType(*arg2))) {
		/*
		 * Postgres divides two integers with an integer division that
		 * truncates towards zero. The / operator of DuckDB always does a
		 * floating point division, its integer division operator is //.
		 */
		ctx->duckdb_op_name = "//";
	} else if (AreStringEqual(op_name, "-") && exprType(*arg1) == DATEOID && exprType(*arg2) == DATEOID) {
		/* An integer in Postgres, but a BIGINT in DuckDB, see pgduckdb_append_result_cast */
		ctx->is_date_difference = true;
	}

	if (ctx->is_likeish_op && IsA(*arg2, FuncExpr)) {
		/*
		 * Postgres parses "x LIKE p ESCAPE e" into "x ~~ like_escape(p, e)",
		 * for ILIKE too. Any other function call is a part of the pattern
		 * itself, like in "x LIKE upper(p)", and keeps the default escape
		 * character.
		 */
		auto arg2_func = (FuncExpr *)*arg2;
		if (arg2_func->funcid == F_LIKE_ESCAPE_TEXT_TEXT || arg2_func->funcid == F_LIKE_ESCAPE_BYTEA_BYTEA) {
			*arg2 = (Node *)linitial(arg2_func->args);
			ctx->escape_pattern = pgduckdb_deparse_expression((Node *)lsecond(arg2_func->args), nullptr, false, false);
		}
	}

	return ctx;
}

void
pg_duckdb_get_oper_expr_prefix(StringInfo buf, void *vctx) {
	auto ctx = static_cast<PGDuckDBGetOperExprContext *>(vctx);
	if (ctx->is_likeish_op && ctx->is_negated) {
		appendStringInfo(buf, "NOT (");
	} else if (ctx->is_date_difference) {
		appendStringInfoChar(buf, '(');
	}
}

void
pg_duckdb_get_oper_expr_middle(StringInfo buf, void *vctx) {
	auto ctx = static_cast<PGDuckDBGetOperExprContext *>(vctx);
	auto op = ctx->duckdb_op_name ? ctx->duckdb_op_name : ctx->pg_op_name;
	appendStringInfo(buf, " %s ", op);
}

void
pg_duckdb_get_oper_expr_suffix(StringInfo buf, void *vctx) {
	auto ctx = static_cast<PGDuckDBGetOperExprContext *>(vctx);
	if (ctx->is_likeish_op) {
		appendStringInfo(buf, " ESCAPE %s", ctx->escape_pattern);

		if (ctx->is_negated) {
			appendStringInfo(buf, ")");
		}
	} else if (ctx->is_date_difference) {
		appendStringInfoString(buf, ")::integer");
	}
}
}
