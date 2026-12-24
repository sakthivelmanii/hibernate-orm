package org.hibernate.dialect.function.json;

import java.util.List;

import jakarta.annotation.Nullable;
import org.hibernate.QueryException;
import org.hibernate.dialect.Dialect;
import org.hibernate.metamodel.model.domain.ReturnableType;
import org.hibernate.sql.ast.spi.query.expression.CastTarget;
import org.hibernate.sql.ast.spi.query.expression.Expression;
import org.hibernate.sql.ast.spi.query.expression.JsonPathPassingClause;
import org.hibernate.sql.ast.spi.query.expression.JsonValueEmptyBehavior;
import org.hibernate.sql.ast.spi.query.expression.JsonValueErrorBehavior;
import org.hibernate.sql.ast.spi.translation.SqlAstTranslator;
import org.hibernate.sql.spi.SqlAppender;
import org.hibernate.type.spi.TypeConfiguration;

import static org.hibernate.sql.ast.spi.query.SqlAstTreeHelper.isNullLiteral;

/**
 * Spanner PostgreSQL json_value function using {@code #>>}.
 */
public class SpannerPostgreSQLJsonValueFunction extends JsonValueFunction {

	public SpannerPostgreSQLJsonValueFunction(TypeConfiguration typeConfiguration) {
		super( typeConfiguration, true, false );
	}

	@Override
	protected void render(
			SqlAppender sqlAppender,
			JsonValueArguments arguments,
			ReturnableType<?> returnType,
			SqlAstTranslator<?> walker) {
		if ( arguments.errorBehavior() != null && arguments.errorBehavior() != JsonValueErrorBehavior.ERROR ) {
			throw new QueryException( "Can't emulate on error clause on Spanner PostgreSQL", (String) null );
		}
		if ( arguments.emptyBehavior() != null && arguments.emptyBehavior() != JsonValueEmptyBehavior.NULL ) {
			throw new QueryException( "Can't emulate on empty clause on Spanner PostgreSQL", (String) null );
		}
		final List<JsonPathHelper.JsonPathElement> jsonPathElements = parseJsonPath(
				arguments.jsonPath(),
				walker,
				"json_value"
		);
		final CastTarget castTarget = arguments.returningType();
		if ( isBinary( castTarget ) ) {
			throw new QueryException( "Spanner PostgreSQL json_value does not support binary returning type", (String) null );
		}
		if ( castTarget != null ) {
			sqlAppender.appendSql( "cast(" );
		}
		appendJsonDocument( sqlAppender, arguments.jsonDocument(), arguments.isJsonType(), walker );
		sqlAppender.appendSql( "#>>" );
		if ( jsonPathElements == null ) {
			sqlAppender.appendSql( "cast(null as text[])" );
		}
		else {
			appendPathArray( sqlAppender, jsonPathElements, arguments.passingClause(), walker );
		}
		if ( castTarget != null ) {
			sqlAppender.appendSql( " as " );
			castTarget.accept( walker );
			sqlAppender.appendSql( ')' );
		}
	}

	private static boolean isBinary(@Nullable CastTarget castTarget) {
		return castTarget != null && castTarget.getJdbcMapping().getJdbcType().isBinary();
	}

	@Nullable
	static List<JsonPathHelper.JsonPathElement> parseJsonPath(
			Expression jsonPathExpression,
			SqlAstTranslator<?> walker,
			String functionName) {
		final String jsonPath;
		try {
			jsonPath = walker.getLiteralValue( jsonPathExpression );
		}
		catch (Exception ex) {
			throw new QueryException(
					"Spanner PostgreSQL " + functionName + " only supports literal json paths, but got " + jsonPathExpression,
					(String) null
			);
		}
		if ( jsonPath == null ) {
			return null;
		}
		if ( jsonPath.isEmpty() ) {
			throw new QueryException(
					"Can't emulate non-simple json path expression: " + jsonPath,
					(String) null
			);
		}
		return JsonPathHelper.parseJsonPathElements( jsonPath );
	}

	static void appendJsonDocument(
			SqlAppender sqlAppender,
			Expression jsonDocument,
			boolean isJsonType,
			SqlAstTranslator<?> walker) {
		final boolean needsCast = !isJsonType || isNullLiteral( jsonDocument );
		if ( needsCast ) {
			sqlAppender.appendSql( "cast(" );
			jsonDocument.accept( walker );
			sqlAppender.appendSql( " as jsonb)" );
		}
		else {
			sqlAppender.appendSql( '(' );
			jsonDocument.accept( walker );
			sqlAppender.appendSql( ')' );
		}
	}

	static void appendPathArray(
			SqlAppender sqlAppender,
			List<JsonPathHelper.JsonPathElement> jsonPathElements,
			@Nullable JsonPathPassingClause jsonPathPassingClause,
			SqlAstTranslator<?> walker) {
		if ( jsonPathElements.isEmpty() ) {
			sqlAppender.appendSql( "cast('{}' as text[])" );
			return;
		}
		sqlAppender.appendSql( "array[" );
		final Dialect dialect = walker.getSessionFactory().getJdbcServices().getDialect();
		char separator = 0;
		for ( JsonPathHelper.JsonPathElement jsonPathElement : jsonPathElements ) {
			if ( separator != 0 ) {
				sqlAppender.appendSql( separator );
			}
			if ( jsonPathElement instanceof JsonPathHelper.JsonAttribute attribute ) {
				dialect.getLiteralSupport().appendLiteral( sqlAppender, attribute.attribute() );
			}
			else if ( jsonPathElement instanceof JsonPathHelper.JsonParameterIndexAccess parameterIndexAccess ) {
				final String parameterName = parameterIndexAccess.parameterName();
				final Expression expression = jsonPathPassingClause == null
						? null
						: jsonPathPassingClause.getPassingExpressions().get( parameterName );
				if ( expression == null ) {
					throw new QueryException(
							"JSON path [" + JsonPathHelper.toJsonPath( jsonPathElements )
									+ "] uses parameter [" + parameterName + "] that is not passed",
							(String) null
					);
				}
				sqlAppender.appendSql( "cast(" );
				expression.accept( walker );
				sqlAppender.appendSql( " as text)" );
			}
			else {
				sqlAppender.appendSql( '\'' );
				sqlAppender.appendSql( ( (JsonPathHelper.JsonIndexAccess) jsonPathElement ).index() );
				sqlAppender.appendSql( '\'' );
			}
			separator = ',';
		}
		sqlAppender.appendSql( ']' );
	}
}
