package be.nabu.eai.module.odata.client;

import static org.junit.Assert.assertEquals;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

import org.junit.Test;

import be.nabu.libs.odata.ODataDefinition;
import be.nabu.libs.odata.parser.ODataDefinitionImpl;
import be.nabu.libs.types.SimpleTypeWrapperFactory;
import be.nabu.libs.types.api.ComplexContent;
import be.nabu.libs.types.api.SimpleType;
import be.nabu.libs.types.base.ComplexElementImpl;
import be.nabu.libs.types.base.SimpleElementImpl;
import be.nabu.libs.types.base.ValueImpl;
import be.nabu.libs.types.binding.json.JSONBinding;
import be.nabu.libs.types.properties.CollectionNameProperty;
import be.nabu.libs.types.properties.ForeignNameProperty;
import be.nabu.libs.types.properties.MinOccursProperty;
import be.nabu.libs.types.structure.Structure;

public class ODataRunnerTest {
	@Test
	public void patchDistinguishesUnmappedNullAndNonNullLookups() throws Exception {
		Structure type = new Structure();
		SimpleType<String> string = SimpleTypeWrapperFactory.getInstance().getWrapper().wrap(String.class);
		type.add(new SimpleElementImpl<>("websiteurl", string, type, new ValueImpl<>(MinOccursProperty.getInstance(), 0)));
		type.add(new SimpleElementImpl<>("_parent_value", string, type, new ValueImpl<>(ForeignNameProperty.getInstance(), "parent")));
		type.add(new ComplexElementImpl("parent", new Structure(), type, new ValueImpl<>(CollectionNameProperty.getInstance(), "accounts")));
		type.add(new SimpleElementImpl<>("parent@odata.bind", string, type));

		ODataDefinitionImpl definition = new ODataDefinitionImpl();
		definition.setNavigationProperties(Collections.emptyList());
		ODataRunner runner = new ODataRunner(new ODataClient("test", null, null) {
			@Override
			public ODataDefinition getDefinition() {
				return definition;
			}
		});

		ComplexContent input = type.newInstance();
		input.set("websiteurl", null);
		assertEquals("{\"websiteurl\": null}", marshal(runner, input, true));

		input = type.newInstance();
		input.set("_parent_value", null);
		assertEquals("{\"parent\": null}", marshal(runner, input, true));

		input = type.newInstance();
		input.set("_parent_value", "key");
		assertEquals("{\"parent@odata.bind\": \"/accounts('key')\"}", marshal(runner, input, true));

		input = type.newInstance();
		input.set("_parent_value", null);
		input.set("parent@odata.bind", "/accounts('other')");
		assertEquals("{\"parent@odata.bind\": \"/accounts('other')\"}", marshal(runner, input, true));

		input = type.newInstance();
		input.set("_parent_value", null);
		assertEquals("{}", marshal(runner, input, false));
	}

	private String marshal(ODataRunner runner, ComplexContent input, boolean patch) throws Exception {
		runner.scanForForeignKeys(input, patch);
		JSONBinding binding = new JSONBinding(input.getType(), StandardCharsets.UTF_8);
		binding.setMarshalNonExistingRequiredFields(false);
		binding.setAllowRaw(true);
		binding.setMarshalExplicitNullValues(patch);
		ByteArrayOutputStream output = new ByteArrayOutputStream();
		binding.marshal(output, input);
		return new String(output.toByteArray(), StandardCharsets.UTF_8);
	}
}
