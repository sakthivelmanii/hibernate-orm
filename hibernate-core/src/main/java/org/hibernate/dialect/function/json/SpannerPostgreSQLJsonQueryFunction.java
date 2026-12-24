package org.hibernate.dialect.function.json;

import java.util.List;

import jakarta.annotation.Nullable;
import org.hibernate.QueryException;
import org.hibernate.metamodel.model.domain.ReturnableType;
import org.hibernate.sql.ast.spi.query.expression.Expression;
import org.hibernate.sql.ast.spi.query.expression.JsonPathPassingClause;
import org.hibernate.sql.ast.spi.query.expression.JsonQueryEmptyBehavior;
import org.hibernate.sql.ast.spi.query.expression.JsonQueryErrorBehavior;
import org.hibernate.sql.ast.spi.query.expression.JsonQueryWrapMode;
import org.hibernate.sql.ast.spi.translation.SqlAstTranslator;
import org.hibernate.sql.spi.SqlAppender;
import org.hibernate.type.spi.TypeConfiguration;

import static org.hibernate.dialect.function.json.SpannerPostgreSQLJsonValueFunction.appendJsonDocument;
import static org.hibernate.dialect.function.json.SpannerPostgreSQLJsonValueFunction.appendPathArray;
import static org.hibernate.dialect.function.json.SpannerPostgreSQLJsonValueFunction.parseJsonPath;

/**
 * Spanner PostgreSQL json_query function using {@code #>}.
 */
public class SpannerPostgreSQLJsonQueryFunction extends JsonQueryFunction {

	public SpannerPostgreSQLJsonQueryFunction(TypeConfiguration typeConfiguration) {
		super( typeConfiguration, true, false );
	}

	@Override
	protected void render(
			SqlAppender sqlAppender,
			JsonQueryArguments arguments,
			ReturnableType<?> returnType,
			SqlAstTranslator<?> walker) {
		if ( arguments.errorBehavior() != null && arguments.errorBehavior() != JsonQueryErrorBehavior.ERROR ) {
			throw new QueryException( "Can't emulate on error clause on Spanner PostgreSQL", (String) null );
		}
		if ( arguments.emptyBehavior() != null && arguments.emptyBehavior() != JsonQueryEmptyBehavior.NULL ) {
			throw new QueryException( "Can't emulate on empty clause on Spanner PostgreSQL", (String) null );
		}
		final List<JsonPathHelper.JsonPathElement> jsonPathElements = parseJsonPath(
				arguments.jsonPath(),
				walker,
				"json_query"
		);
		if ( jsonPathElements == null ) {
			appendJsonDocument( sqlAppender, arguments.jsonDocument(), arguments.isJsonType(), walker );
			sqlAppender.appendSql( "#>cast(null as text[])" );
			return;
		}
		final JsonQueryWrapMode wrapMode = arguments.wrapMode();
		if ( wrapMode == JsonQueryWrapMode.WITH_WRAPPER ) {
			sqlAppender.appendSql( "case when " );
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
			sqlAppender.appendSql( " is not null then jsonb_build_array(" );
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
			sqlAppender.appendSql( ") end" );
		}
		else if ( wrapMode == JsonQueryWrapMode.WITH_CONDITIONAL_WRAPPER ) {
			sqlAppender.appendSql( "case when " );
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
			sqlAppender.appendSql( " is null then null when jsonb_typeof(" );
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
			sqlAppender.appendSql( ") in ('array','object') then " );
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
			sqlAppender.appendSql( " else jsonb_build_array(" );
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
			sqlAppender.appendSql( ") end" );
		}
		else {
			appendJsonExtract(
					sqlAppender,
					arguments.jsonDocument(),
					jsonPathElements,
					arguments.isJsonType(),
					arguments.passingClause(),
					walker
			);
		}
	}

	private static void appendJsonExtract(
			SqlAppender sqlAppender,
			Expression jsonDocumentExpression,
			List<JsonPathHelper.JsonPathElement> jsonPathElements,
			boolean isJsonType,
			@Nullable JsonPathPassingClause jsonPathPassingClause,
			SqlAstTranslator<?> walker) {
		appendJsonDocument( sqlAppender, jsonDocumentExpression, isJsonType, walker );
		if ( !jsonPathElements.isEmpty() ) {
			sqlAppender.appendSql( "#>" );
			appendPathArray( sqlAppender, jsonPathElements, jsonPathPassingClause, walker );
		}
	}
}
