package org.hibernate.dialect.function.json;

import java.util.List;

import org.hibernate.QueryException;
import org.hibernate.metamodel.model.domain.ReturnableType;
import org.hibernate.sql.ast.spi.query.expression.JsonExistsErrorBehavior;
import org.hibernate.sql.ast.spi.translation.SqlAstTranslator;
import org.hibernate.sql.spi.SqlAppender;
import org.hibernate.type.spi.TypeConfiguration;

import static org.hibernate.dialect.function.json.SpannerPostgreSQLJsonValueFunction.appendJsonDocument;
import static org.hibernate.dialect.function.json.SpannerPostgreSQLJsonValueFunction.appendPathArray;
import static org.hibernate.dialect.function.json.SpannerPostgreSQLJsonValueFunction.parseJsonPath;

/**
 * Spanner PostgreSQL json_exists function using {@code #>}.
 */
public class SpannerPostgreSQLJsonExistsFunction extends JsonExistsFunction {

	public SpannerPostgreSQLJsonExistsFunction(TypeConfiguration typeConfiguration) {
		super( typeConfiguration, true, false );
	}

	@Override
	protected void render(
			SqlAppender sqlAppender,
			JsonExistsArguments arguments,
			ReturnableType<?> returnType,
			SqlAstTranslator<?> walker) {
		if ( arguments.errorBehavior() != null && arguments.errorBehavior() != JsonExistsErrorBehavior.ERROR ) {
			throw new QueryException( "Can't emulate on error clause on Spanner PostgreSQL", (String) null );
		}
		final List<JsonPathHelper.JsonPathElement> jsonPathElements = parseJsonPath(
				arguments.jsonPath(),
				walker,
				"json_exists"
		);
		sqlAppender.appendSql( "case when " );
		appendJsonDocument( sqlAppender, arguments.jsonDocument(), arguments.isJsonType(), walker );
		sqlAppender.appendSql( " is not null then " );
		if ( jsonPathElements == null ) {
			sqlAppender.appendSql( "cast(null as boolean)" );
		}
		else if ( jsonPathElements.isEmpty() ) {
			sqlAppender.appendSql( "true" );
		}
		else {
			sqlAppender.appendSql( '(' );
			appendJsonDocument( sqlAppender, arguments.jsonDocument(), arguments.isJsonType(), walker );
			sqlAppender.appendSql( "#>" );
			appendPathArray( sqlAppender, jsonPathElements, arguments.passingClause(), walker );
			sqlAppender.appendSql( ") is not null" );
		}
		sqlAppender.appendSql( " end" );
	}
}
