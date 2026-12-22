'use strict'; {
  const { h } = HFS
  const { Box, Btn } = HFS.admin.components
  const pluginId = HFS.getPluginKey()

  async function saveAndSendOrder(values) {
    await HFS.apiCall('set_plugin', { id: pluginId, config: values })
    return HFS.customRestCall(pluginId + ':triggerUpgrade')
  }

  // Native HFS plugin-options dialog.
  HFS.onEvent('pluginBeforeOptions:', ({ values }) => {
    if (!values || !values.isMaster) return null
    return h(Box, { sx: { mb: 2, display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 1.5 } },
      h(Btn, {
        variant: 'contained',
        color: 'warning',
        confirm: 'Broadcast the upgrade order to all slave nodes?',
        doneMessage: 'Upgrade order sent',
        onClick: () => saveAndSendOrder(values),
      }, 'Broadcast Upgrade Order'),
      h('span', { style: { fontSize: '0.875rem', opacity: 0.75 } },
        "Slaves download compatible plugins from this server's plugins folder; storage folders, same-version plugins, and plugins that do not match the slave's OS/architecture are skipped."))
  })

  // Plugins-Optimizer's own plugin settings panel uses a vanilla-DOM UI.
  // It asks other plugins for simple action descriptors instead of rendering React.
  HFS.onEvent('pluginsOptimizerActions:', ({ values } = {}) => {
    if (!values || !values.isMaster) return null
    return {
      id: 'broadcast-upgrade-order',
      label: 'Broadcast Upgrade Order',
      title: 'Save the current settings and broadcast an upgrade order to all slave nodes',
      primary: true,
      confirm: 'Broadcast the upgrade order to all slave nodes?',
      confirmLabel: 'Broadcast',
      run: async currentValues => {
        if (!currentValues || !currentValues.isMaster) throw new Error('Enable Master Mode first')
        await saveAndSendOrder(currentValues)
        HFS.dialogLib.toast('Upgrade order sent', 'success')
        return true
      }
    }
  })
}
