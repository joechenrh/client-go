package locate

import (
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/apipb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"

	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/testutils"
)

// mockPDClient wraps a mock PD client and lets tests control LoadKeyspace.
type mockPDClient struct {
	pd.Client
	meta *keyspacepb.KeyspaceMeta
}

func (c *mockPDClient) LoadKeyspace(ctx context.Context, name string) (*keyspacepb.KeyspaceMeta, error) {
	return c.meta, nil
}

func TestGetKeyspaceIDRejectsV3Identity(t *testing.T) {
	re := require.New(t)
	client, cluster, _, err := testutils.NewMockTiKV("", nil)
	re.NoError(err)
	defer client.Close()
	meta := &keyspacepb.KeyspaceMeta{
		State: keyspacepb.KeyspaceState_ENABLED,
		Keyspace: &keyspacepb.KeyspaceMeta_KeyspaceIdentity{
			KeyspaceIdentity: &apipb.KeyspaceIdentity{NamespaceId: 1, KeyspaceId: 2},
		},
	}
	pdClient := &mockPDClient{Client: mocktikv.NewPDClient(cluster), meta: meta}
	_, err = GetKeyspaceID(pdClient, "foo")
	re.Error(err)
}

func TestNewCodecPDClientWithKeyspace(t *testing.T) {
	rawPD := mocktikv.NewPDClient(nil)
	defer rawPD.Close()
	for _, state := range []keyspacepb.KeyspaceState{
		keyspacepb.KeyspaceState_ENABLED,
		keyspacepb.KeyspaceState_DISABLED,
		keyspacepb.KeyspaceState_ARCHIVED,
		keyspacepb.KeyspaceState_TOMBSTONE,
	} {
		t.Run(state.String(), func(t *testing.T) {
			meta := &keyspacepb.KeyspaceMeta{Name: "foo", State: state}
			client, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, &mockPDClient{rawPD, meta}, "foo")
			if state == keyspacepb.KeyspaceState_ENABLED {
				require.NoError(t, err)
				require.NotNil(t, client)
				return
			}
			require.Nil(t, client)
			require.ErrorContains(t, err, "foo")
			require.ErrorContains(t, err, state.String())
		})
	}

	pdClient := &mockPDClient{Client: rawPD, meta: &keyspacepb.KeyspaceMeta{Name: "bar"}}
	_, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "foo")
	require.ErrorContains(t, err, "foo")
	require.ErrorContains(t, err, "bar")

	pdClient.meta.Name = apicodec.DefaultKeyspaceName
	_, err = NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "")
	require.NoError(t, err)
	pdClient.meta.Name = ""
	_, err = NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "foo")
	require.NoError(t, err)

	pdClient.meta.Keyspace = &keyspacepb.KeyspaceMeta_KeyspaceIdentity{
		KeyspaceIdentity: &apipb.KeyspaceIdentity{NamespaceId: 1, KeyspaceId: 2},
	}
	_, err = NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "foo")
	require.ErrorContains(t, err, "API V3")
}
