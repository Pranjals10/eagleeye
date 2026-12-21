import pytest
from unittest.mock import Mock, patch, MagicMock


class TestAPIKeySecurityFix:
    """Test suite for API key security improvements"""

    @patch('energy_nb_renewable_forecast.dbutils')
    def test_api_key_retrieved_from_secrets_manager(self, mock_dbutils):
        """Test that API key is retrieved from secrets management"""
        mock_dbutils.secrets.get.return_value = "secure-api-key-from-vault"
        
        # Re-import to trigger the code execution
        import importlib
        import energy_nb_renewable_forecast
        importlib.reload(energy_nb_renewable_forecast)
        
        mock_dbutils.secrets.get.assert_called_once_with(
            scope="energy-scope", 
            key="renewable-api-key"
        )
        assert energy_nb_renewable_forecast.api_key == "secure-api-key-from-vault"

    @patch('energy_nb_renewable_forecast.dbutils')
    def test_api_key_not_hardcoded(self, mock_dbutils):
        """Test that hardcoded API key is no longer present"""
        mock_dbutils.secrets.get.return_value = "secure-key"
        
        import importlib
        import energy_nb_renewable_forecast
        importlib.reload(energy_nb_renewable_forecast)
        
        # Verify the old hardcoded key is not used
        assert energy_nb_renewable_forecast.api_key != "energy_renew-api-key-ABCDEFGHIJKLMNOPQRSTUVWXYZ1234"

    @patch('energy_nb_renewable_forecast.dbutils')
    def test_raises_error_when_api_key_not_found(self, mock_dbutils):
        """Test that ValueError is raised when API key is not found"""
        mock_dbutils.secrets.get.return_value = None
        
        with pytest.raises(ValueError, match="API key not found in secrets management"):
            import importlib
            import energy_nb_renewable_forecast
            importlib.reload(energy_nb_renewable_forecast)

    @patch('energy_nb_renewable_forecast.dbutils')
    def test_raises_error_when_api_key_is_empty_string(self, mock_dbutils):
        """Test that ValueError is raised when API key is empty string"""
        mock_dbutils.secrets.get.return_value = ""
        
        with pytest.raises(ValueError, match="API key not found in secrets management"):
            import importlib
            import energy_nb_renewable_forecast
            importlib.reload(energy_nb_renewable_forecast)

    @patch('energy_nb_renewable_forecast.dbutils')
    def test_correct_scope_and_key_parameters(self, mock_dbutils):
        """Test that correct scope and key parameters are used"""
        mock_dbutils.secrets.get.return_value = "valid-key"
        
        import importlib
        import energy_nb_renewable_forecast
        importlib.reload(energy_nb_renewable_forecast)
        
        call_args = mock_dbutils.secrets.get.call_args
        assert call_args[1]['scope'] == "energy-scope"
        assert call_args[1]['key'] == "renewable-api-key"

    @patch('energy_nb_renewable_forecast.dbutils')
    def test_api_key_whitespace_only_raises_error(self, mock_dbutils):
        """Test that whitespace-only API key raises error"""
        mock_dbutils.secrets.get.return_value = "   "
        
        # Whitespace is truthy but should be caught by validation
        import importlib