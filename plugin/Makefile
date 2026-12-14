REBAR ?= rebar3
PLUGIN_VSN ?= 1.0.0
PLUGIN_TAR := _build/default/emqx_plugrel/emqx_plugin_kafka-$(PLUGIN_VSN).tar.gz

.PHONY: all compile test rel clean

all: rel

compile:
	$(REBAR) compile

test:
	$(REBAR) eunit

rel:
	$(REBAR) emqx_plugrel tar
	@echo "Built EMQX 6.3.3 plugin package: $(PLUGIN_TAR)"

clean:
	$(REBAR) clean
	rm -rf _build
