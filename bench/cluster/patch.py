"""Teaches a copy of Restate's load generator two things: to talk to clot, and to spread its connections to Restate over the machines
itself, because there's no Kubernetes Service here that does it.

    patch.py LOADGEN_FOLDER
"""
import sys, os, shutil

here, to = os.path.dirname(os.path.abspath(__file__)), sys.argv[1]
shutil.copy(f"{here}/target_clot.go", to)


def edit(name, *changes):
    text = open(f"{to}/{name}").read()
    for a, b in changes:
        assert text.count(a) == 1, (name, a, text.count(a))
        text = text.replace(a, b)
    open(f"{to}/{name}", "w").write(text)


edit("config.go",
     ("\tDBOSURL             string\n", "\tDBOSURL             string\n\tClotURLs            string\n\tClotToken           string\n\tRestateHosts        string\n"),
     ('[]string{"restate", "temporal", "dbos"}', '[]string{"restate", "temporal", "dbos", "clot"}'),
     ('\tfs.StringVar(&c.DBOSURL,', '\tfs.StringVar(&c.ClotURLs, "clot", "http://localhost:7878", "clot: the addresses of all machines, with commas in between")\n'
      '\tc.ClotToken = os.Getenv("CLOT_TOKEN")\n'
      '\tfs.StringVar(&c.RestateHosts, "restate-hosts", "", "Restate: HOST:PORT,... of all machines. The connections are spread over them, and one whose machine is gone goes to the next")\n'
      '\tfs.StringVar(&c.DBOSURL,'))
edit("main.go", ('\tcase "dbos":\n\t\treturn newDBOSTarget', '\tcase "clot":\n\t\treturn newClotTarget(c), nil\n\tcase "dbos":\n\t\treturn newDBOSTarget'))
edit("target_restate.go", ("newH2Pool(c.RestateConnections,", 'newH2Pool(c.RestateHosts, c.RestateConnections,'))
edit("target_http.go",
     ("func newH2Pool(n int,", """// dialOver opens connection i to hosts[i], as far as that one answers.
func dialOver(hosts string, i int) func(context.Context, string, string) (net.Conn, error) {
	d := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	if hosts == "" {
		return d.DialContext
	}
	all := strings.Split(hosts, ",")
	return func(ctx context.Context, network, _ string) (conn net.Conn, err error) {
		for k := range all {
			if conn, err = d.DialContext(ctx, network, all[(i+k)%len(all)]); err == nil {
				return conn, nil
			}
		}
		return nil, err
	}
}

func newH2Pool(hosts string, n int,"""),
     ("\tfor range max(1, n) {", "\tfor i := range max(1, n) {"),
     ("\t\t\tProxy:              nil,\n\t\t\tDialContext:        (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,\n\t\t\tProtocols:",
      "\t\t\tProxy:              nil,\n\t\t\tDialContext:        dialOver(hosts, i),\n\t\t\tProtocols:"),
     ('\t"net/http"\n', '\t"net/http"\n\t"strings"\n'))
edit("tools.go",
     ('\tcase "temporal":\n\t\tclients, err := dialTemporal(c)\n\t\tif err != nil {\n\t\t\treturn err\n', '''\tcase "clot":
		t := newClotTarget(c)
		do = func(ctx context.Context, i int) error {
			e := entityID(i)
			_, err := t.run(ctx, "preload-"+e, e, "init", "0,0,0,0,0,0,0,0,0,0")
			return err
		}
	case "temporal":
		clients, err := dialTemporal(c)
		if err != nil {
			return err
'''),
     ('\tcase "temporal":\n\t\tclients, err := dialTemporal(c)\n\t\tif err != nil {\n\t\t\treturn nil, err\n', '''\tcase "clot":
		t := newClotTarget(c)
		r := parallel(ctx, c.Parallelism, 0, len(entities), func(ctx context.Context, i int) error {
			return withRetries(ctx, func(ctx context.Context) error {
				vals, err := t.counters(ctx, entities[i])
				if err != nil {
					return err
				}
				return set(entities[i], vals)
			})
		})
		return out, r.err

	case "temporal":
		clients, err := dialTemporal(c)
		if err != nil {
			return nil, err
'''))
